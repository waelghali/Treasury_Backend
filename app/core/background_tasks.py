# app/core/background_tasks.py

import asyncio
import logging
import json
import os
from datetime import date, datetime, timedelta

from typing import List, Dict, Any, Optional

from sqlalchemy.orm import Session, selectinload
from sqlalchemy import exc, and_, or_, func
from app.database import SessionLocal
# Pydantic
from pydantic import EmailStr

from app.schemas.all_schemas import SystemNotificationCreate
from app.crud.crud import crud_system_notification
import requests
def BeautifulSoup(*args, **kwargs):
    from bs4 import BeautifulSoup as _BS
    return _BS(*args, **kwargs)
from urllib.parse import urljoin

# Application Imports
import app.models as models
from app.core.email_service import (
    get_customer_email_settings, 
    send_email
)
from app.services.unified_email_builder import (
    build_standard_email_html,
    build_alert_email_html,
    build_transaction_email_html
)
from app.core.routing import get_frontend_base_url

from app.crud.crud import (
    crud_customer,
    crud_customer_configuration,
    crud_lg_instruction,
    crud_user,
    crud_template,
    crud_lg_record,
    log_action,
)
from app.constants import (
    GlobalConfigKey,
    UserRole,
    LgStatusEnum,
    SubscriptionStatus,
    SubscriptionNotificationType,
    ACTION_TYPE_LG_UNDELIVERED_INSTRUCTIONS_REPORT,
    AUDIT_ACTION_TYPE_LG_UNDELIVERED_INSTRUCTIONS_REPORT_SENT,
    AUDIT_ACTION_TYPE_PRINT_REMINDER_SENT,
    AUDIT_ACTION_TYPE_PRINT_ESCALATION_SENT,
    ACTION_TYPE_LG_RELEASE,
    ACTION_TYPE_LG_LIQUIDATE,
    ACTION_TYPE_LG_DECREASE_AMOUNT,
    ACTION_TYPE_LG_ACTIVATE_NON_OPERATIVE,
    # A1/A2/A3/A7 new constants
    AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_FIRST,
    AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_SECOND,
    AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRED_NOTIFICATION,
    AUDIT_ACTION_TYPE_REFERENCE_EXPIRY_REMINDER,
    AUDIT_ACTION_TYPE_LG_REFERENCE_VALIDITY_FLAGGED,
    AUDIT_ACTION_TYPE_FACILITY_UTILIZATION_ALERT,
    AUDIT_ACTION_TYPE_FACILITY_EXPIRY_ALERT,
)

import pytz
EEST_TIMEZONE = pytz.timezone('Africa/Cairo')

# Configuration
logger = logging.getLogger(__name__)


# --- Helper Functions ---

def _get_common_cc_emails(db: Session, customer_id: int) -> List[str]:
    """Helper to parse the common communication list config."""
    config = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.COMMON_COMMUNICATION_LIST
    )
    cc_emails = []
    if config and config.get('effective_value'):
        try:
            parsed = json.loads(config['effective_value'])
            if isinstance(parsed, list):
                cc_emails = [e for e in parsed if isinstance(e, str) and "@" in e]
        except json.JSONDecodeError:
            logger.warning(f"Invalid JSON in COMMON_COMMUNICATION_LIST for customer {customer_id}.")
    return list(set(cc_emails))

def _get_int_config(db: Session, customer_id: int, key: GlobalConfigKey, default: int = None) -> Optional[int]:
    """Helper to safely get an integer configuration value."""
    config = crud_customer_configuration.get_customer_config_or_global_fallback(db, customer_id, key)
    try:
        if config and config.get('effective_value') is not None:
            return int(config['effective_value'])
    except ValueError:
        logger.error(f"Invalid integer for config '{key.value}' for customer {customer_id}.")
    return default


def _get_bool_config(db: Session, customer_id: int, key: GlobalConfigKey, default: bool = False) -> bool:
    """Helper to safely get a boolean configuration value (supports 'true'/'false' and legacy '1'/'0')."""
    config = crud_customer_configuration.get_customer_config_or_global_fallback(db, customer_id, key)
    if config and config.get('effective_value') is not None:
        val = str(config['effective_value']).strip().lower()
        if val in ('true', '1', 'yes', 'on'):
            return True
        if val in ('false', '0', 'no', 'off'):
            return False
    return default


# --- Background Tasks ---

async def run_daily_undelivered_instructions_report(db: Session):
    """
    Identifies undelivered LG instructions and emails Corporate Admins using modern SaaS design.
    """
    logger.info("Starting task: Undelivered LG Instructions Report.")
    
    customers = crud_customer.get_all(db)
    if not customers:
        logger.info("No active customers found.")
        return

    for customer in customers:
        try:
            # 1. Fetch Configuration
            start_days = _get_int_config(db, customer.id, GlobalConfigKey.NUMBER_OF_DAYS_SINCE_ISSUANCE_TO_REPORT_UNDELIVERED)
            stop_days = _get_int_config(db, customer.id, GlobalConfigKey.NUMBER_OF_DAYS_SINCE_ISSUANCE_TO_STOP_REPORTING_UNDELIVERED)

            if start_days is None or stop_days is None:
                continue # Warning logged in helper
            
            if start_days >= stop_days:
                logger.warning(f"Customer {customer.id}: Report start days ({start_days}) >= stop days ({stop_days}). Skipping.")
                continue

            # 2. Get Data
            undelivered = crud_lg_instruction.get_undelivered_instructions_for_reporting(
                db, customer.id, start_days, stop_days
            )
            if not undelivered:
                continue

            # 3. Get Recipients
            admins = crud_user.get_users_by_role_for_customer(db, customer.id, UserRole.CORPORATE_ADMIN)
            to_emails = [a.email for a in admins if a.email]
            
            if not to_emails:
                logger.warning(f"No Corporate Admins for customer {customer.id}.")
                log_action(db, None, "REPORT_GENERATION_FAILED", "Customer", customer.id, 
                           {"reason": "No Admin emails"}, customer.id, None)
                continue

            cc_emails = _get_common_cc_emails(db, customer.id)

            # 4. Build Modern HTML content
            rows = []
            for inst in undelivered:
                lg = inst.lg_record
                days_pending = (date.today() - inst.instruction_date.date()).days
                rows.append(f"""
                    <tr style="border-bottom: 1px solid #e2e8f0;">
                        <td style="padding: 10px 12px; font-weight: 600; color: #0f172a;">{lg.lg_number}</td>
                        <td style="padding: 10px 12px; color: #334155;">{inst.instruction_type}</td>
                        <td style="padding: 10px 12px; color: #64748b;">{inst.serial_number}</td>
                        <td style="padding: 10px 12px; color: #64748b;">{inst.instruction_date.strftime('%Y-%m-%d')}</td>
                        <td style="padding: 10px 12px;"><span style="background: #fef2f2; color: #dc2626; font-size: 11px; font-weight: 700; padding: 3px 8px; border-radius: 9999px; display: inline-block;">{days_pending} days</span></td>
                        <td style="padding: 10px 12px; color: #334155;">{lg.issuing_bank.name if lg.issuing_bank else 'N/A'}</td>
                        <td style="padding: 10px 12px; font-weight: 600; color: #0f172a;">{lg.lg_currency.iso_code if lg.lg_currency else ''} {float(lg.lg_amount):,.2f}</td>
                        <td style="padding: 10px 12px; color: #64748b;">{lg.internal_owner_contact.email if lg.internal_owner_contact else 'N/A'}</td>
                    </tr>
                """)
            
            table_html = f"""
                <div style="overflow-x: auto; margin-top: 16px;">
                    <table style="width:100%; border-collapse: collapse; font-family: sans-serif; font-size: 13px; text-align: left; background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden;">
                        <thead>
                            <tr style="background-color: #f8fafc; color: #475569; font-weight: 600; text-transform: uppercase; font-size: 11px; letter-spacing: 0.05em; border-bottom: 2px solid #e2e8f0;">
                                <th style="padding: 10px 12px;">LG Number</th>
                                <th style="padding: 10px 12px;">Type</th>
                                <th style="padding: 10px 12px;">Serial</th>
                                <th style="padding: 10px 12px;">Date</th>
                                <th style="padding: 10px 12px;">Days Pending</th>
                                <th style="padding: 10px 12px;">Bank</th>
                                <th style="padding: 10px 12px;">Amount</th>
                                <th style="padding: 10px 12px;">Owner</th>
                            </tr>
                        </thead>
                        <tbody>{"".join(rows)}</tbody>
                    </table>
                </div>
            """

            subject = f"Action Required · {len(undelivered)} Undelivered LG Letter(s)"

            body = build_alert_email_html(
                customer_name=customer.name,
                title=f"🚨 Undelivered LG Instructions Report ({len(undelivered)} Pending)",
                alert_type="warning",
                message=f"The following {len(undelivered)} LG instruction(s) were issued between {start_days} and {stop_days} days ago but have not yet been marked as delivered to the issuing bank. Please review and update custody status.",
                details_table_html=table_html,
                cta_text="View Action Center",
                cta_url=f"{get_frontend_base_url()}/corporate-admin/issuance/action-center",
                recipient_name="Corporate Administrator"
            )

            email_settings, email_method = get_customer_email_settings(db, customer.id)
            sent = await send_email(
                db=db, to_emails=to_emails, cc_emails=cc_emails,
                subject_template=subject, body_template=body, template_data={},
                email_settings=email_settings, sender_name=customer.name
            )

            # 6. Audit Log
            audit_type = AUDIT_ACTION_TYPE_LG_UNDELIVERED_INSTRUCTIONS_REPORT_SENT if sent else "REPORT_GENERATION_FAILED"
            log_action(
                db, None, audit_type, "Customer", customer.id,
                {
                    "count": len(undelivered),
                    "recipients": to_emails,
                    "method": email_method,
                    "reason": "Email sent" if sent else "Email failed"
                }, customer.id, None
            )

        except Exception as e:
            db.rollback()
            logger.error(f"Error processing undelivered report for customer {customer.id}: {e}", exc_info=True)
        finally:
            db.commit()

    logger.info("Finished task: Undelivered LG Instructions Report.")



async def proactively_correct_customer_configs(global_config_id: int):
    """
    Triggered by API: Re-validates customer configs against global changes.
    Creates its own DB session to ensure connection remains open.
    """
    logger.info(f"Starting config correction for GlobalConfig ID: {global_config_id}")
    
    # NEW: Create a fresh session specifically for this background task
    db = SessionLocal()
    
    try:
        corrections = crud_customer_configuration.revalidate_customer_configs_for_global_change(
            db, global_config_id
        )
        db.commit()

        if corrections:
            # Group by customer
            grouped = {}
            for c in corrections:
                grouped.setdefault(c['customer_id'], []).append(c)

            for cust_id, items in grouped.items():
                await _send_config_correction_notification(db, cust_id, items)
        
        logger.info(f"Config correction complete. Corrected {len(corrections)} entries.")

    except Exception as e:
        db.rollback()
        logger.error(f"Error in config correction: {e}", exc_info=True)
        # We try to log the failure, but if the DB is the cause, this might fail too
        try:
            log_action(db, None, "TASK_PROCESSING_FAILED", "GlobalConfiguration", global_config_id,
                   {"reason": str(e)})
            db.commit()
        except Exception:
            pass
    finally:
        # CRITICAL: Always close the session when the background task is done
        db.close()

async def _send_config_correction_notification(db: Session, customer_id: int, corrections: List[Dict[str, Any]]):
    customer = db.query(models.Customer).filter(models.Customer.id == customer_id).first()
    if not customer: return

    admins = db.query(models.User).filter(
        models.User.customer_id == customer_id,
        models.User.role == UserRole.CORPORATE_ADMIN,
        models.User.is_deleted == False
    ).all()
    
    to_emails = [a.email for a in admins if a.email]
    if not to_emails: return

    rows = "".join([
        f"""<tr style="border-bottom: 1px solid #e2e8f0;">
            <td style="padding: 10px 12px; font-weight: 600; color: #0f172a;">{c['global_config_key']}</td>
            <td style="padding: 10px 12px; color: #64748b;">{c['old_value']}</td>
            <td style="padding: 10px 12px; font-weight: 700; color: #16a34a;">{c['new_value']}</td>
        </tr>"""
        for c in corrections
    ])

    table_html = f"""
        <div style="overflow-x: auto; margin-top: 16px;">
            <table style="width:100%; border-collapse: collapse; font-family: sans-serif; font-size: 13px; text-align: left; background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden;">
                <thead>
                    <tr style="background-color: #f8fafc; color: #475569; font-weight: 600; text-transform: uppercase; font-size: 11px; letter-spacing: 0.05em; border-bottom: 2px solid #e2e8f0;">
                        <th style="padding: 10px 12px;">Configuration Key</th>
                        <th style="padding: 10px 12px;">Old Value</th>
                        <th style="padding: 10px 12px;">Adjusted Value</th>
                    </tr>
                </thead>
                <tbody>{rows}</tbody>
            </table>
        </div>
    """

    html_body = build_alert_email_html(
        customer_name=customer.name,
        title="⚙️ Configuration Automatically Adjusted",
        alert_type="info",
        message=f"Some configuration settings for {customer.name} have been automatically adjusted to comply with updated global system policies.",
        details_table_html=table_html,
        cta_text="View Settings",
        cta_url=f"{get_frontend_base_url()}/corporate-admin/module-configs",
        recipient_name="Corporate Administrator"
    )

    email_settings, _ = get_customer_email_settings(db, customer.id)
    await send_email(
        db=db, to_emails=to_emails, 
        subject_template="Configuration Update · Policy Adjustment",
        body_template=html_body, template_data={}, 
        email_settings=email_settings, sender_name=customer.name
    )



async def run_daily_print_reminders(db: Session):
    logger.info("Running daily print reminders and escalation task...")
    TYPES_TO_PRINT = [
        ACTION_TYPE_LG_RELEASE, ACTION_TYPE_LG_LIQUIDATE,
        ACTION_TYPE_LG_DECREASE_AMOUNT, ACTION_TYPE_LG_ACTIVATE_NON_OPERATIVE
    ]

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()
    if not customers: return

    current_time = datetime.now(EEST_TIMEZONE)

    for customer in customers:
        try:
            # 1. Check Configs
            d_remind = _get_int_config(db, customer.id, GlobalConfigKey.DAYS_FOR_FIRST_PRINT_REMINDER, 2)
            d_escalate = _get_int_config(db, customer.id, GlobalConfigKey.DAYS_FOR_PRINT_ESCALATION, 5)

            if not (0 < d_remind < d_escalate):
                logger.warning(f"Invalid print reminder config for Customer {customer.id} ({d_remind} vs {d_escalate}). Skipping.")
                continue

            # 2. Find Approved Requests
            requests = db.query(models.ApprovalRequest).filter(
                models.ApprovalRequest.customer_id == customer.id,
                models.ApprovalRequest.status == models.ApprovalRequestStatusEnum.APPROVED,
                models.ApprovalRequest.entity_type == "LGRecord",
                models.ApprovalRequest.action_type.in_(TYPES_TO_PRINT),
                models.ApprovalRequest.related_instruction_id.isnot(None)
            ).options(
                selectinload(models.ApprovalRequest.related_instruction).selectinload(models.LGInstruction.lg_record).selectinload(models.LGRecord.lg_currency),
                selectinload(models.ApprovalRequest.maker_user),
                selectinload(models.ApprovalRequest.checker_user),
            ).all()

            # Group eligible items by maker user
            maker_batches = {}

            for req in requests:
                inst = req.related_instruction
                if not inst or inst.is_printed or not req.maker_user or not req.maker_user.email:
                    continue

                # Get the date from the database
                created_at = inst.instruction_date
                if isinstance(created_at, date) and not isinstance(created_at, datetime):
                    created_at = datetime.combine(created_at, datetime.min.time())

                if created_at.tzinfo is None:
                    created_at = created_at.replace(tzinfo=EEST_TIMEZONE)
                else:
                    created_at = created_at.astimezone(EEST_TIMEZONE)

                days_old = (current_time - created_at).days
                req_details = req.request_details or {}
                status = req_details.get("print_notification_status", "NONE")

                # Determine Action Mode
                action_mode = None
                if days_old >= d_escalate and status in ["REMINDER_SENT", "NONE"]:
                    action_mode = "ESCALATE"
                elif days_old >= d_remind and status == "NONE":
                    action_mode = "REMIND"

                if not action_mode:
                    continue

                is_escalation = (action_mode == "ESCALATE")
                maker_key = req.maker_user.email.strip().lower()

                if maker_key not in maker_batches:
                    maker_batches[maker_key] = []

                maker_batches[maker_key].append({
                    "req": req,
                    "inst": inst,
                    "days_old": days_old,
                    "action_mode": action_mode,
                    "is_escalation": is_escalation,
                    "maker_user": req.maker_user,
                    "checker_user": req.checker_user,
                })

            if not maker_batches:
                continue

            email_settings, email_method = get_customer_email_settings(db, customer.id)
            common_cc_emails = _get_common_cc_emails(db, customer.id)

            # Send 1 consolidated digest email per Maker
            for maker_email, items in maker_batches.items():
                has_escalation = any(item["is_escalation"] for item in items)
                
                to_emails = [items[0]["maker_user"].email]
                cc_emails = list(common_cc_emails)
                
                if has_escalation:
                    for item in items:
                        if item["is_escalation"] and item["checker_user"] and item["checker_user"].email:
                            cc_emails.append(item["checker_user"].email)
                
                cc_emails = [e for e in set(cc_emails) if e not in to_emails]

                # Build Consolidated Table Rows
                rows = []
                for item in items:
                    inst = item["inst"]
                    req = item["req"]
                    days_old = item["days_old"]
                    is_esc = item["is_escalation"]
                    lg_num = inst.lg_record.lg_number if inst.lg_record else "N/A"
                    act_label = req.action_type.replace('_', ' ').title()
                    badge_color = "#dc2626" if is_esc else "#d97706"
                    badge_bg = "#fef2f2" if is_esc else "#fffbeb"
                    status_text = "⚠️ Escalated" if is_esc else "📋 Reminder"

                    rows.append(f"""
                        <tr style="border-bottom: 1px solid #e2e8f0;">
                            <td style="padding: 10px 12px; font-weight: 600; color: #0f172a;">{lg_num}</td>
                            <td style="padding: 10px 12px; color: #334155;">{act_label}</td>
                            <td style="padding: 10px 12px; color: #64748b; font-family: monospace;">#{inst.serial_number}</td>
                            <td style="padding: 10px 12px; color: #64748b;">{inst.instruction_date.strftime('%Y-%m-%d')}</td>
                            <td style="padding: 10px 12px; text-align: center;">
                                <span style="background: {badge_bg}; color: {badge_color}; font-size: 11px; font-weight: 700; padding: 3px 8px; border-radius: 9999px; display: inline-block;">
                                    {days_old} days ({status_text})
                                </span>
                            </td>
                            <td style="padding: 10px 12px; color: #64748b; font-size: 12px;">{item['checker_user'].email if item['checker_user'] else 'N/A'}</td>
                        </tr>
                    """)

                table_html = f"""
                    <table style="width:100%; border-collapse: collapse; font-family: sans-serif; font-size: 13px; text-align: left; background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden;">
                        <thead>
                            <tr style="background-color: #f8fafc; color: #475569; font-weight: 600; text-transform: uppercase; font-size: 11px; letter-spacing: 0.05em; border-bottom: 2px solid #e2e8f0;">
                                <th style="padding: 10px 12px;">LG Number</th>
                                <th style="padding: 10px 12px;">Action Type</th>
                                <th style="padding: 10px 12px;">Instruction Serial</th>
                                <th style="padding: 10px 12px;">Approved Date</th>
                                <th style="padding: 10px 12px; text-align: center;">Days Pending</th>
                                <th style="padding: 10px 12px;">Checker</th>
                            </tr>
                        </thead>
                        <tbody>{"".join(rows)}</tbody>
                    </table>
                """

                alert_type = "critical" if has_escalation else "warning"
                title_text = f"⚠️ Action Required: {len(items)} Approved LG Physical Print(s) Pending"
                subject = f"{'Escalation' if has_escalation else 'Print Reminder'} · {len(items)} Approved LG Letter(s)"
                recipient_display = items[0]["maker_user"].email.split('@')[0]

                email_body_html = build_alert_email_html(
                    customer_name=customer.name,
                    title=title_text,
                    alert_type=alert_type,
                    message=f"The following {len(items)} approved LG instruction(s) have not yet been marked as printed for physical bank delivery. Please review, print, and mark them in the Action Center.",
                    details_table_html=table_html,
                    cta_text="View Action Center",
                    cta_url=f"{get_frontend_base_url()}/corporate-admin/issuance/action-center",
                    recipient_name=recipient_display
                )

                sent = await send_email(
                    db=db, to_emails=to_emails, cc_emails=cc_emails,
                    subject_template=subject, body_template=email_body_html, template_data={},
                    email_settings=email_settings, sender_name=customer.name
                )

                if sent:
                    for item in items:
                        req = item["req"]
                        req_details = req.request_details or {}
                        req_details["print_notification_status"] = "ESCALATION_SENT" if item["is_escalation"] else "REMINDER_SENT"
                        req.request_details = req_details
                        db.add(req)

                        audit_type = AUDIT_ACTION_TYPE_PRINT_ESCALATION_SENT if item["is_escalation"] else AUDIT_ACTION_TYPE_PRINT_REMINDER_SENT
                        log_action(db, None, audit_type, "ApprovalRequest", req.id, {
                            "recipient": to_emails,
                            "notification_type": "PRINT_ESCALATION" if item["is_escalation"] else "PRINT_REMINDER",
                            "days_overdue": item["days_old"],
                            "batch_total": len(items)
                        }, customer.id, req.entity_id)
                    db.flush()
                else:
                    logger.error(f"Failed to send consolidated print reminders to {to_emails} for customer {customer.id}")

        except Exception as e:
            db.rollback()
            logger.error(f"Error in print reminders for customer {customer.id}: {e}", exc_info=True)
            log_action(db, None, "TASK_PROCESSING_FAILED", "Customer", customer.id, {"reason": str(e)})

    logger.info("Print reminders task completed.")


async def run_daily_renewal_reminders(db: Session):
    """
    Orchestrates the execution of LG renewal reminders:
    - Unified Owner-grouped weekly digest (with Treasury/Admins CC'd) + separate critical (<= 3d) alerts.
    - Smart Mobile Alerts for LG Custody.
    """
    logger.info("Starting renewal reminders.")

    # Unified Renewal Digest & Critical Alerts (grouped by Internal Owner, CC'ing Treasury & Admins)
    try:
        await crud_lg_record.run_internal_owner_renewal_reminders(db)
    except Exception as e:
        db.rollback()
        logger.error(f"Error in consolidated Owner/Treasury renewal reminders: {e}", exc_info=True)

    # Smart Mobile Alerts for LG Custody (Inaction Escalation, Undelivered Letters, Day 0 Cutoff)
    try:
        from app.services.notifications.lg_custody_service import run_lg_custody_mobile_alerts_sweep
        await run_lg_custody_mobile_alerts_sweep(db)
    except Exception as e:
        db.rollback()
        logger.error(f"Error in Feature 3 (LG Custody Mobile Alerts): {e}", exc_info=True)

    logger.info("Renewal reminders completed.")


async def run_daily_subscription_status_update(db: Session):
    """
    Checks and updates subscription status, sending notifications for expiration/grace.
    """
    logger.info("Starting subscription status update.")
    
    customers = crud_customer.get_all(db)
    today = datetime.now(EEST_TIMEZONE).date()

    for customer in customers:
        try:
            # Refresh data
            customer = crud_customer.get_with_relations(db, customer.id)
            if not customer or not customer.subscription_plan:
                continue

            days_left = (customer.end_date.date() - today).days

            # 1. Pre-Expiry Reminders
            if days_left == 30:
                await _send_sub_notification(db, customer, SubscriptionNotificationType.RENEWAL_REMINDER_30_DAYS,
                    f"Subscription Renewal Reminder: {customer.name}",
                    f"Your subscription expires in 30 days on {customer.end_date.date()}.")
            elif days_left == 7:
                await _send_sub_notification(db, customer, SubscriptionNotificationType.RENEWAL_REMINDER_7_DAYS,
                    f"Urgent: Subscription Expiring Soon for {customer.name}",
                    f"Your subscription expires in 7 days on {customer.end_date.date()}.")

            # 2. Status Updates
            new_status = customer.status
            
            if today > customer.end_date.date():
                grace_days = _get_int_config(db, customer.id, GlobalConfigKey.GRACE_PERIOD_DAYS, 30)
                
                if (today - customer.end_date.date()).days <= grace_days:
                    new_status = SubscriptionStatus.GRACE
                else:
                    new_status = SubscriptionStatus.EXPIRED
            else:
                new_status = SubscriptionStatus.ACTIVE

            if new_status != customer.status:
                prev_status = customer.status
                customer.status = new_status
                db.add(customer)
                db.flush()

                if new_status == SubscriptionStatus.GRACE:
                    await _send_sub_notification(db, customer, SubscriptionNotificationType.GRACE_PERIOD_START,
                        f"Subscription Expired: Grace Period Started",
                        f"Your subscription expired. You are in a read-only grace period.")
                elif new_status == SubscriptionStatus.EXPIRED:
                    await _send_sub_notification(db, customer, SubscriptionNotificationType.EXPIRED,
                        f"Subscription Fully Expired",
                        f"Account locked. Grace period has passed.")
                
                logger.info(f"Customer {customer.id} status changed: {prev_status} -> {new_status}")

            db.commit()

        except Exception as e:
            db.rollback()
            logger.error(f"Error updating subscription for customer {customer.id}: {e}", exc_info=True)
    
    logger.info("Subscription status update completed.")


async def _send_sub_notification(db: Session, customer: models.Customer, type_enum: SubscriptionNotificationType, subject: str, body_text: str):
    """Internal helper to send subscription emails with modern SaaS design."""
    admins = crud_user.get_users_by_role_for_customer(db, customer.id, UserRole.CORPORATE_ADMIN)
    to_emails = [a.email for a in admins if a.email]
    
    if not to_emails:
        return

    cc_emails = _get_common_cc_emails(db, customer.id)
    email_settings, method = get_customer_email_settings(db, customer.id)

    status_str = customer.status.value.upper() if hasattr(customer.status, 'value') else str(customer.status).upper()
    if status_str == "ACTIVE":
        status_html = "<span style='color: #16a34a; font-weight: 700;'>ACTIVE</span>"
    elif status_str == "GRACE":
        status_html = "<span style='color: #d97706; font-weight: 700;'>GRACE PERIOD</span>"
    else:
        status_html = "<span style='color: #dc2626; font-weight: 700;'>EXPIRED</span>"

    plan_name = customer.subscription_plan.name if customer.subscription_plan else "Enterprise Subscription"
    expiry_str = customer.end_date.strftime("%Y-%m-%d") if customer.end_date else "N/A"

    body_html = build_transaction_email_html(
        customer_name=customer.name,
        title=subject,
        transaction_ref=plan_name,
        transaction_type="Subscription Plan",
        key_value_dict={
            "Customer Name": customer.name,
            "Subscription Plan": plan_name,
            "Expiration Date": expiry_str,
            "Current Status": status_html
        },
        summary_text=body_text,
        cta_text="Manage Subscription",
        cta_url=f"{get_frontend_base_url()}/corporate-admin/module-configs",
        recipient_name="Corporate Administrator"
    )

    sent, error_reason = await send_email(
        db=db, to_emails=to_emails, cc_emails=cc_emails, subject_template=subject,
        body_template=body_html, template_data={},
        email_settings=email_settings, sender_name=customer.name
    )

    log_action(
        db, None, f"NOTIFICATION_{'SENT' if sent else 'FAILED'}_{type_enum.value}", 
        "Customer", customer.id,
        {"recipients": to_emails, "cc_recipients": cc_emails, "subject": subject, "reason": error_reason if not sent else None}, customer.id
    )



async def run_daily_lg_status_update(db: Session):
    """
    Updates LG records to 'EXPIRED' if past expiry date.
    A2: Also sends notification when an LG expires.
    """
    logger.info("Starting LG status update to EXPIRED.")
    
    today = datetime.now(EEST_TIMEZONE).date()
    
    # Batch query for expired LGs with eager-loaded relationships
    expired_lgs = db.query(models.LGRecord).filter(
        models.LGRecord.expiry_date < today,
        models.LGRecord.lg_status_id == LgStatusEnum.VALID.value,
        models.LGRecord.is_deleted == False
    ).options(
        selectinload(models.LGRecord.customer),
        selectinload(models.LGRecord.lg_currency),
    ).all()
    
    if not expired_lgs:
        logger.info("No expired LGs found.")
        return

    count = 0
    for lg in expired_lgs:
        try:
            lg.lg_status_id = LgStatusEnum.EXPIRED.value
            db.add(lg)
            
            log_action(
                db, None, "LG_STATUS_UPDATE_EXPIRED", "LGRecord", lg.id,
                {"old_status": "VALID", "new_status": "EXPIRED", "reason": "Expiry date passed"},
                lg.customer_id, lg.id
            )

            # A2: Send in-app notification for expired LG
            try:
                users = db.query(models.User).filter(
                    models.User.customer_id == lg.customer_id,
                    models.User.is_deleted == False,
                    models.User.role.in_([models.UserRole.END_USER, models.UserRole.CORPORATE_ADMIN])
                ).all()
                start_dt = datetime.now() - timedelta(days=1)
                end_dt = datetime.now() + timedelta(days=30)
                for user in users:
                    notif = SystemNotificationCreate(
                        content=f"LG {lg.lg_number} ({lg.lg_currency.iso_code if lg.lg_currency else ''} {float(lg.lg_amount):,.2f}) has expired.",
                        notification_type="LG_EXPIRED",
                        link=f"/lg-records/{lg.id}",
                        start_date=start_dt,
                        end_date=end_dt,
                        target_user_ids=[user.id],
                        target_customer_ids=[lg.customer_id],
                        display_frequency="once",
                    )
                    crud_system_notification.create(db, obj_in=notif, user_id=1)
                log_action(
                    db, None, AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRED_NOTIFICATION,
                    "LGRecord", lg.id,
                    {"lg_number": lg.lg_number, "notified_users": len(users)},
                    lg.customer_id, lg.id
                )
            except Exception as notif_err:
                logger.error(f"Failed to send expiry notification for LG {lg.id}: {notif_err}")

            count += 1
        except Exception as e:
            logger.error(f"Failed to expire LG {lg.id}: {e}")
            # Don't break the loop, try next LG

    db.commit()
    logger.info(f"Updated {count} LG records to EXPIRED.")



async def run_hourly_cbe_news_sync(db: Session):
    """
    This task automatically grabs news from the CBE website
    and puts it into your system notifications.
    """
    logger.info("Starting CBE News Scraper...")
    
    url = "https://www.cbe.org.eg/ar/news-publications/news"
    base_url = "https://www.cbe.org.eg"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"}
    response = soup = news_items = None

    try:
        # 1. Get the news from the website
        response = await asyncio.to_thread(requests.get, url, headers=headers, timeout=10)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")
        news_items = soup.find_all("h3")

        for item in news_items[:3]:
            link_tag = item.find("a")
            if not link_tag:
                continue

            title = item.get_text(strip=True)
            link = urljoin(base_url, link_tag.get("href"))

            # 2. Check if we already added this news (to avoid duplicates)
            exists = db.query(models.SystemNotification).filter(
                models.SystemNotification.link == link,
                models.SystemNotification.is_deleted == False
            ).first()

            if not exists:
                # 3. Prepare the notification settings
                # Start is set to yesterday to ensure it shows up immediately
                start_dt = datetime.now() - timedelta(days=1) 
                # End is set to 1 week from now
                end_dt = datetime.now() + timedelta(days=7)

                new_notif = SystemNotificationCreate(
                    content=title,
                    link=link,
                    start_date=start_dt,
                    end_date=end_dt,
                    is_active=True,
                    notification_type="cbe",
                    animation_type="fade",
                    display_frequency="repeat-x-times",
                    max_display_count=2,
                    is_popup=False,
                    popup_action_label="Acknowledge",
                    target_customer_ids=[], # Empty means 'Show to All Customers'
                    target_user_ids=[],     # Empty means 'Show to All Users'
                    target_roles=[]         # Empty means 'Show to All Roles'
                )

                # 4. Save it to your database
                crud_system_notification.create(
                    db, 
                    obj_in=new_notif, 
                    user_id=1 # Using System Admin ID
                )
                
                # 3. Prepare the notification settings
                # Start is set to yesterday to ensure it shows up immediately
                start_dt = datetime.now() - timedelta(days=1) 
                # End is set to 1 week from now
                end_dt = datetime.now() + timedelta(days=7)

                new_notif = SystemNotificationCreate(
                    content=title,
                    link=link,
                    start_date=start_dt,
                    end_date=end_dt,
                    is_active=True,
                    notification_type="cbe",
                    animation_type="fade",
                    display_frequency="repeat-x-times",
                    max_display_count=1,
                    is_popup=True,
                    popup_action_label="Acknowledge",
                    image_url="gs://lg_custody_bucket/system_notifications/images/CBE_Logo.jpg",
                    target_customer_ids=[], # Empty means 'Show to All Customers'
                    target_user_ids=[],     # Empty means 'Show to All Users'
                    target_roles=[]         # Empty means 'Show to All Roles'
                )

                # 4. Save it to your database
                crud_system_notification.create(
                    db, 
                    obj_in=new_notif, 
                    user_id=1 # Using System Admin ID
                )
        
        db.commit()
        logger.info("CBE News Sync complete.")

    except requests.exceptions.RequestException as req_err:
        db.rollback()
        logger.warning(f"CBE news sync skipped (network/HTTP unavailable): {req_err}")
    except Exception as e:
        db.rollback()
        logger.error(f"Failed to sync CBE news: {e}")
    finally:
        try:
            del news_items
            del soup
            del response
        except Exception:
            pass
        import gc
        gc.collect()


async def run_daily_exchange_rate_sync(db: Session):
    logger.info("Starting Daily CBE Exchange Rate Sync...")
    
    url = "https://www.cbe.org.eg/en/economic-research/statistics/cbe-exchange-rates"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }

    # Map CBE names to your Currency.iso_code
    mapping = {
        "US Dollar": "USD", "Euro": "EUR", "Pound Sterling": "GBP",
        "Swiss Franc": "CHF", "Japanese Yen 100": "JPY", "Saudi Riyal": "SAR",
        "Kuwaiti Dinar": "KWD", "UAE Dirham": "AED", "Chinese Yuan": "CNY",
        "Canadian Dollar": "CAD", "Danish Krone": "DKK", "Norwegian Krone": "NOK",
        "Swedish Krona": "SEK", "Australian Dollar": "AUD", "Bahraini Dinar": "BHD",
        "Omani Riyal": "OMR", "Qatari Riyal": "QAR", "Jordanian Dinar": "JOD"
    }

    try:
        response = await asyncio.to_thread(requests.get, url, headers=headers, timeout=20)
        response.raise_for_status()
        soup = BeautifulSoup(response.content, "html.parser")
        
        table = soup.find("table")
        if not table:
            logger.error("CBE Exchange Rate table not found on page.")
            return

        rows = table.find_all("tr")
        today_date = datetime.now(EEST_TIMEZONE).date()
        sync_count = 0

        for row in rows:
            cols = row.find_all("td")
            if len(cols) >= 3:
                cbe_name = cols[0].get_text(strip=True)
                iso_code = mapping.get(cbe_name)

                if not iso_code:
                    continue # Skip if currency not in our mapping

                try:
                    buy = float(cols[1].get_text(strip=True))
                    sell = float(cols[2].get_text(strip=True))
                except ValueError:
                    continue # Skip if rates are not numbers (headers)

                # 1. Get the currency ID from your existing table
                currency = db.query(models.Currency).filter(models.Currency.iso_code == iso_code).first()
                if not currency:
                    logger.warning(f"Currency {iso_code} found on CBE but not in our database. Skipping.")
                    continue

                # 2. Prevent Duplication: Check if rate already exists for today
                existing_rate = db.query(models.CurrencyExchangeRate).filter(
                    models.CurrencyExchangeRate.currency_id == currency.id,
                    models.CurrencyExchangeRate.rate_date == today_date
                ).first()

                if not existing_rate:
                    new_rate = models.CurrencyExchangeRate(
                        currency_id=currency.id,
                        buy_rate=buy,
                        sell_rate=sell,
                        rate_date=today_date
                    )
                    db.add(new_rate)
                    sync_count += 1
        
        db.commit()
        logger.info(f"CBE Exchange Rate Sync complete. Added {sync_count} new rates.")

        # C4: Run FX breach check after rates are updated
        try:
            await _check_fx_breach_auto_suspend(db)
        except Exception as breach_err:
            logger.error(f"FX breach check failed (non-blocking): {breach_err}", exc_info=True)

    except requests.exceptions.RequestException as req_err:
        db.rollback()
        logger.warning(f"CBE exchange rate sync skipped (network/HTTP unavailable): {req_err}")
    except Exception as e:
        db.rollback()
        logger.error(f"Error syncing CBE exchange rates: {e}", exc_info=True)


async def run_daily_cbe_lending_rate_sync(db: Session):
    """
    Daily sync of Central Bank of Egypt (CBE) Policy Interest Rates:
    - Overnight Lending Rate
    - Overnight Deposit Rate
    - Mid-Corridor Rate (Arithmetic Average: (Lending + Deposit) / 2)
    Fetches the policy rates from CBE or updates CBE_OVERNIGHT_LENDING_RATE,
    CBE_OVERNIGHT_DEPOSIT_RATE, and CBE_MID_CORRIDOR_RATE in global_configurations.
    Gracefully defaults to:
      - Lending: 20.00%
      - Deposit: 19.00%
      - Arithmetic Mid Corridor: 19.50%
    """
    logger.info("Starting Daily CBE Policy Rates (Lending, Deposit, Mid-Corridor) Sync...")
    from sqlalchemy import cast, String, text
    from app.models import GlobalConfiguration
    from app.constants import GlobalConfigKey

    urls = [
        "https://www.cbe.org.eg/en/economic-research/statistics/overnight-deposit-and-lending-rate",
        "https://www.cbe.org.eg/ar/economic-research/statistics/overnight-deposit-and-lending-rate",
        "https://www.cbe.org.eg/en/monetary-policy/key-cbe-interest-rates",
    ]
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }

    def _parse_rate(text_val: str):
        cand_clean = text_val.replace("%", "").replace("٪", "").strip()
        try:
            val = float(cand_clean)
            if 5.0 <= val <= 45.0:
                return val
        except ValueError:
            pass
        return None

    def _is_lending_label(txt: str) -> bool:
        return "lending" in txt or "الإقراض" in txt or "الاقراض" in txt

    def _is_deposit_label(txt: str) -> bool:
        return "deposit" in txt or "الإيداع" in txt or "الايداع" in txt

    scraped_lending = None
    scraped_deposit = None
    for url in urls:
        try:
            response = await asyncio.to_thread(requests.get, url, headers=headers, timeout=15)
            if response.status_code == 200:
                soup = BeautifulSoup(response.content, "html.parser")
                tables = soup.find_all("table")
                for table in tables:
                    text_content = table.get_text()
                    if any(w in text_content for w in ["Lending", "Deposit", "Overnight", "الإيداع", "الإقراض"]):
                        rows = table.find_all("tr")
                        # 1. Column-based table structure (CBE official statistics page: headers in row 0, values in row 1)
                        if len(rows) >= 2:
                            header_cols = [c.get_text(strip=True).lower() for c in rows[0].find_all(["th", "td"])]
                            value_cols = [c.get_text(strip=True) for c in rows[1].find_all(["td", "th"])]
                            for idx, h_text in enumerate(header_cols):
                                if idx < len(value_cols):
                                    parsed = _parse_rate(value_cols[idx])
                                    if parsed is not None:
                                        if _is_lending_label(h_text) and scraped_lending is None:
                                            scraped_lending = parsed
                                        elif _is_deposit_label(h_text) and scraped_deposit is None:
                                            scraped_deposit = parsed

                        # 2. Fallback: Row-based table structure (label and value in same row)
                        if scraped_lending is None or scraped_deposit is None:
                            for row in rows:
                                cols = [c.get_text(strip=True) for c in row.find_all(["td", "th"])]
                                row_text = " ".join(cols).lower()
                                if _is_lending_label(row_text) and scraped_lending is None:
                                    for candidate in cols:
                                        parsed = _parse_rate(candidate)
                                        if parsed is not None:
                                            scraped_lending = parsed
                                            break
                                if _is_deposit_label(row_text) and scraped_deposit is None:
                                    for candidate in cols:
                                        parsed = _parse_rate(candidate)
                                        if parsed is not None:
                                            scraped_deposit = parsed
                                            break
                        if scraped_lending is not None and scraped_deposit is not None:
                            break
            if scraped_lending is not None and scraped_deposit is not None:
                break
        except Exception as scrape_err:
            logger.warning(f"CBE interest rate fetch attempt ({url}) had warning: {scrape_err}")

    # Preserve existing DB rate if CBE website is temporarily unreachable; only use hardcoded seed if DB is empty
    existing_lending_val = None
    existing_deposit_val = None
    if scraped_lending is None or scraped_deposit is None:
        try:
            l_cfg = db.query(GlobalConfiguration).filter(
                cast(GlobalConfiguration.key, String) == GlobalConfigKey.CBE_OVERNIGHT_LENDING_RATE.value,
                GlobalConfiguration.is_deleted == False
            ).first()
            if l_cfg and l_cfg.value_default:
                existing_lending_val = float(l_cfg.value_default)
            d_cfg = db.query(GlobalConfiguration).filter(
                cast(GlobalConfiguration.key, String) == GlobalConfigKey.CBE_OVERNIGHT_DEPOSIT_RATE.value,
                GlobalConfiguration.is_deleted == False
            ).first()
            if d_cfg and d_cfg.value_default:
                existing_deposit_val = float(d_cfg.value_default)
        except Exception:
            pass

    effective_lending = scraped_lending if scraped_lending is not None else (existing_lending_val if existing_lending_val is not None else 21.0)
    effective_deposit = scraped_deposit if scraped_deposit is not None else (existing_deposit_val if existing_deposit_val is not None else 20.0)
    effective_mid = round((effective_lending + effective_deposit) / 2.0, 4)

    # Persist all 3 rate benchmarks to global configurations
    rates_to_persist = [
        (GlobalConfigKey.CBE_OVERNIGHT_LENDING_RATE, effective_lending, "CBE Overnight Lending Rate (%)"),
        (GlobalConfigKey.CBE_OVERNIGHT_DEPOSIT_RATE, effective_deposit, "CBE Overnight Deposit Rate (%)"),
        (GlobalConfigKey.CBE_MID_CORRIDOR_RATE, effective_mid, "CBE Mid-Corridor Rate: (Lending + Deposit) / 2 (%)"),
    ]

    for key_enum, val_num, desc in rates_to_persist:
        try:
            cfg = db.query(GlobalConfiguration).filter(
                cast(GlobalConfiguration.key, String) == key_enum.value,
                GlobalConfiguration.is_deleted == False
            ).first()
            if cfg:
                cfg.value_default = str(val_num)
                db.commit()
                logger.info(f"{desc} updated to {val_num}%.")
            else:
                db.execute(text(f"ALTER TYPE globalconfigkey ADD VALUE IF NOT EXISTS '{key_enum.value}';"))
                db.commit()
                new_cfg = GlobalConfiguration(
                    key=key_enum,
                    value_min="0",
                    value_max="100",
                    value_default=str(val_num),
                    unit="percentage",
                    description=desc,
                    module_tags=["quotation", "quotations"],
                    is_deleted=False,
                )
                db.add(new_cfg)
                db.commit()
                logger.info(f"{desc} created and set to {val_num}%.")
        except Exception as e:
            db.rollback()
            logger.error(f"Error persisting {key_enum.value}: {e}", exc_info=True)

    # 4. Record snapshot into immutable historical timeseries table
    try:
        from app.models.models import CBEInterestRateHistory
        from datetime import date
        today = date.today()
        existing_history = db.query(CBEInterestRateHistory).filter(
            CBEInterestRateHistory.rate_date == today
        ).first()

        source_label = "CBE_OFFICIAL_WEBSITE" if scraped_lending is not None else "CBE_BASELINE_CORRIDOR"
        if existing_history:
            existing_history.lending_rate = effective_lending
            existing_history.deposit_rate = effective_deposit
            existing_history.mid_corridor_rate = effective_mid
            existing_history.source = source_label
        else:
            new_history = CBEInterestRateHistory(
                rate_date=today,
                lending_rate=effective_lending,
                deposit_rate=effective_deposit,
                mid_corridor_rate=effective_mid,
                source=source_label
            )
            db.add(new_history)
        db.commit()
        logger.info(f"Recorded CBE interest rate history for {today}: Lending={effective_lending}%, Deposit={effective_deposit}%, Mid={effective_mid}%.")
    except Exception as hist_err:
        db.rollback()
        logger.error(f"Error recording CBE interest rate history: {hist_err}", exc_info=True)


run_daily_cbe_interest_rates_sync = run_daily_cbe_lending_rate_sync


def get_quotation_eval_rate_details(db: Session, customer_id: Optional[int] = None) -> dict:
    """
    Computes detailed evaluation rate components for quotation alternative value dates and T-Bills:
    R_eval = CBE_MID_CORRIDOR_RATE + QUOTATION_VALUE_DATE_INTEREST_MARGIN
    Where CBE_MID_CORRIDOR_RATE is the arithmetic average of Lending and Deposit rates:
      CBE_MID_CORRIDOR_RATE = (CBE_LENDING + CBE_DEPOSIT) / 2.0
    Default CBE rates: Lending 20.00%, Deposit 19.00% -> Mid 19.50%
    Default customer margin: 0.25%
    Total default: 19.75%
    """
    from sqlalchemy import cast, String
    from app.models import GlobalConfiguration
    from app.constants import GlobalConfigKey
    from app.crud.crud_config import crud_customer_configuration

    cbe_mid = None
    lending = 21.0
    deposit = 20.0

    # 1. Try reading the arithmetic mid corridor rate directly
    try:
        mid_cfg = db.query(GlobalConfiguration).filter(
            cast(GlobalConfiguration.key, String) == GlobalConfigKey.CBE_MID_CORRIDOR_RATE.value,
            GlobalConfiguration.is_deleted == False
        ).first()
        if mid_cfg and mid_cfg.value_default:
            cbe_mid = float(mid_cfg.value_default)
    except Exception:
        cbe_mid = None

    # 2. If mid not set, calculate from lending and deposit configs
    try:
        lending_cfg = db.query(GlobalConfiguration).filter(
            cast(GlobalConfiguration.key, String) == GlobalConfigKey.CBE_OVERNIGHT_LENDING_RATE.value,
            GlobalConfiguration.is_deleted == False
        ).first()
        if lending_cfg and lending_cfg.value_default:
            lending = float(lending_cfg.value_default)
    except Exception:
        pass

    try:
        deposit_cfg = db.query(GlobalConfiguration).filter(
            cast(GlobalConfiguration.key, String) == GlobalConfigKey.CBE_OVERNIGHT_DEPOSIT_RATE.value,
            GlobalConfiguration.is_deleted == False
        ).first()
        if deposit_cfg and deposit_cfg.value_default:
            deposit = float(deposit_cfg.value_default)
    except Exception:
        pass

    if cbe_mid is None:
        cbe_mid = round((lending + deposit) / 2.0, 4)

    margin = 0.25
    if customer_id:
        try:
            cfg_dict = crud_customer_configuration.get_customer_config_or_global_fallback(
                db, customer_id, GlobalConfigKey.QUOTATION_VALUE_DATE_INTEREST_MARGIN
            )
            if cfg_dict and cfg_dict.get("effective_value") is not None:
                margin = float(cfg_dict["effective_value"])
        except Exception:
            margin = 0.25
    else:
        try:
            margin_cfg = db.query(GlobalConfiguration).filter(
                cast(GlobalConfiguration.key, String) == GlobalConfigKey.QUOTATION_VALUE_DATE_INTEREST_MARGIN.value,
                GlobalConfiguration.is_deleted == False
            ).first()
            if margin_cfg and margin_cfg.value_default:
                margin = float(margin_cfg.value_default)
        except Exception:
            margin = 0.25

    return {
        "cbe_mid": cbe_mid,
        "cbe_lending": lending,
        "cbe_deposit": deposit,
        "margin": margin,
        "eval_rate": round(cbe_mid + margin, 4)
    }


def get_effective_quotation_eval_rate(db: Session, customer_id: Optional[int] = None) -> float:
    return get_quotation_eval_rate_details(db, customer_id)["eval_rate"]


async def _check_fx_breach_auto_suspend(db: Session):
    """
    C4: FX Breach Auto-Suspend.
    For each active multi-currency facility with fx_breach_auto_suspend=True:
    1. Recalculate total exposure at CURRENT FX rates
    2. If recalculated exposure > facility total limit → suspend the facility
    3. Notify Corp Admin
    
    Runs immediately after exchange rate sync (not as a standalone task).
    """
    from app.models.models_issuance import (
        IssuanceFacility, IssuanceExposureEntry
    )
    from app.services.fx_service import fx_service
    from decimal import Decimal

    logger.info("--- START: FX Breach Auto-Suspend Check ---")

    facilities = db.query(IssuanceFacility).filter(
        IssuanceFacility.status == "ACTIVE",
        IssuanceFacility.multi_currency_allowed == True,
        IssuanceFacility.fx_breach_auto_suspend == True,
        IssuanceFacility.is_deleted == False,
    ).all()

    suspended_count = 0
    for facility in facilities:
        try:
            # Get all active exposure entries
            entries = db.query(IssuanceExposureEntry).filter(
                IssuanceExposureEntry.facility_id == facility.id,
                IssuanceExposureEntry.is_active == True
            ).all()

            if not entries:
                continue

            # Recalculate total exposure at current FX rates
            recalculated_total = Decimal("0")
            for entry in entries:
                if entry.original_currency_id == facility.currency_id:
                    # Same currency — no conversion needed
                    recalculated_total += entry.original_amount_delta or Decimal("0")
                else:
                    # Convert from original currency to facility currency at current rate
                    converted, _ = fx_service.convert(
                        db,
                        Decimal(str(entry.original_amount_delta or 0)),
                        entry.original_currency_id,
                        facility.currency_id,
                        allow_ai=False,
                    )
                    if converted is not None:
                        recalculated_total += converted
                    else:
                        # Can't convert — use the stored equivalent as fallback
                        recalculated_total += entry.facility_equivalent_delta or Decimal("0")

            # Add initial utilization from sub-limits
            for sl in facility.sub_limits:
                recalculated_total += Decimal(str(getattr(sl, 'initial_utilization', 0) or 0))

            # Check breach
            total_limit = Decimal(str(facility.total_limit_amount))
            if recalculated_total > total_limit:
                breach_pct = float((recalculated_total - total_limit) / total_limit * 100)
                logger.warning(
                    f"FX BREACH: Facility {facility.id} ({facility.facility_name}) "
                    f"limit={total_limit}, recalculated={recalculated_total}, "
                    f"breach={breach_pct:.1f}%"
                )

                facility.status = "FX_SUSPENDED"
                db.add(facility)

                # In-app notification to Corp Admin
                try:
                    admins = db.query(models.User).filter(
                        models.User.customer_id == facility.customer_id,
                        models.User.role == "corporate_admin",
                        models.User.is_deleted == False
                    ).all()

                    for admin in admins:
                        notif = SystemNotificationCreate(
                            content=(
                                f"⚠️ Facility '{facility.facility_name}' has been auto-suspended due to FX breach. "
                                f"Current exposure: {float(recalculated_total):,.2f} exceeds limit {float(total_limit):,.2f} "
                                f"(+{breach_pct:.1f}%). Please review and reactivate if appropriate."
                            ),
                            notification_type="FX_BREACH_SUSPEND",
                            link="/corporate-admin/issuance/facilities",
                            start_date=datetime.now() - timedelta(days=1),
                            end_date=datetime.now() + timedelta(days=30),
                            target_user_ids=[admin.id],
                            target_customer_ids=[facility.customer_id],
                            display_frequency="once",
                        )
                        crud_system_notification.create(db, obj_in=notif, user_id=1)
                except Exception as notif_err:
                    logger.error(f"Failed to send FX breach notification: {notif_err}")

                log_action(
                    db, None, AUDIT_ACTION_TYPE_FACILITY_UTILIZATION_ALERT,
                    "IssuanceFacility", facility.id,
                    {
                        "reason": "FX_BREACH_AUTO_SUSPEND",
                        "recalculated_total": str(recalculated_total),
                        "total_limit": str(total_limit),
                        "breach_pct": f"{breach_pct:.1f}%"
                    },
                    facility.customer_id
                )
                suspended_count += 1

        except Exception as e:
            logger.error(f"Error checking FX breach for facility {facility.id}: {e}", exc_info=True)

    if suspended_count:
        db.commit()
        logger.warning(f"FX Breach: Suspended {suspended_count} facilities.")
    logger.info("--- END: FX Breach Auto-Suspend Check ---")


# ==============================================================================
# A1: ISSUANCE LG EXPIRY REMINDERS
# ==============================================================================

async def run_daily_issuance_lg_expiry_reminders(db: Session):
    """
    A1: Sends expiry reminders for Issued LGs (issuance module).
    Simplified: single tier using FIRST_REMINDER_DAYS + repeat INTERVAL.
    """
    from app.models.models_issuance import IssuedLGRecord, IssuanceRequest
    logger.info("--- START: Issuance LG Expiry Reminders ---")
    current_date_only = date.today()

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()
    if not customers:
        logger.info("No active customers found.")
        return

    for customer in customers:
        try:
            reminder_days = _get_int_config(db, customer.id, GlobalConfigKey.ISSUANCE_LG_EXPIRY_FIRST_REMINDER_DAYS, 30)
            second_reminder_days = _get_int_config(db, customer.id, GlobalConfigKey.ISSUANCE_LG_EXPIRY_SECOND_REMINDER_DAYS, 14)
            interval_cfg = _get_int_config(db, customer.id, GlobalConfigKey.ISSUANCE_LG_EXPIRY_REMINDER_INTERVAL, 7)

            logger.info(f"[Customer: {customer.id}] Issuance expiry config: first={reminder_days}d, second={second_reminder_days}d, interval={interval_cfg}d")

            eligible_lgs = db.query(IssuedLGRecord).filter(
                IssuedLGRecord.customer_id == customer.id,
                IssuedLGRecord.status == "ACTIVE",
                IssuedLGRecord.expiry_date != None,
                IssuedLGRecord.expiry_date >= current_date_only
            ).options(
                selectinload(IssuedLGRecord.customer),
                selectinload(IssuedLGRecord.currency),
                selectinload(IssuedLGRecord.bank),
                selectinload(IssuedLGRecord.current_owner),
            ).all()

            logger.info(f"[Customer: {customer.id}] Found {len(eligible_lgs)} active issued LGs.")

            start_dt = datetime.now() - timedelta(days=1)
            end_dt = datetime.now() + timedelta(days=30)

            for lg in eligible_lgs:
                lg_expiry_val = lg.expiry_date.date() if hasattr(lg.expiry_date, 'date') and callable(lg.expiry_date.date) else lg.expiry_date
                days_left = (lg_expiry_val - current_date_only).days

                if days_left > reminder_days:
                    continue

                is_urgent_phase = days_left <= second_reminder_days
                audit_type = (
                    AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_SECOND
                    if is_urgent_phase
                    else AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_FIRST
                )

                # Anti-spam check across both reminder phases
                last_reminder = db.query(models.AuditLog).filter(
                    models.AuditLog.entity_id == lg.id,
                    models.AuditLog.entity_type == "IssuedLGRecord",
                    models.AuditLog.action_type.in_([
                        AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_FIRST,
                        AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_SECOND,
                    ])
                ).order_by(models.AuditLog.timestamp.desc()).first()

                is_critical_daily = days_left <= 3

                should_send = False
                if not last_reminder:
                    should_send = True
                else:
                    last_date = last_reminder.timestamp.date() if hasattr(last_reminder.timestamp, 'date') else last_reminder.timestamp
                    crossed_into_second_threshold = (
                        is_urgent_phase
                        and last_reminder.action_type == AUDIT_ACTION_TYPE_ISSUANCE_LG_EXPIRY_REMINDER_FIRST
                        and last_date < current_date_only
                    )
                    if is_critical_daily and last_date < current_date_only:
                        should_send = True
                    elif crossed_into_second_threshold:
                        should_send = True
                    elif (current_date_only - last_date).days >= interval_cfg:
                        should_send = True

                if should_send:
                    logger.info(f" -> Issued LG {lg.lg_ref_number}: Sending expiry reminder (urgent={is_urgent_phase}). {days_left} days left.")
                    users = db.query(models.User).filter(
                        models.User.customer_id == customer.id,
                        models.User.is_deleted == False,
                        models.User.role.in_([models.UserRole.END_USER, models.UserRole.CORPORATE_ADMIN])
                    ).all()
                    prefix = "URGENT: " if is_urgent_phase else ""
                    for user in users:
                        user_role_path = "corporate-admin" if user.role == models.UserRole.CORPORATE_ADMIN else "end-user"
                        notif = SystemNotificationCreate(
                            content=f"{prefix}Issued LG {lg.lg_ref_number} ({lg.currency.iso_code if lg.currency else ''} {float(lg.current_amount):,.2f}) expires in {days_left} days.",
                            notification_type="ISSUANCE_LG_EXPIRY",
                            link=f"/{user_role_path}/issuance/issued-lgs",
                            start_date=start_dt,
                            end_date=end_dt,
                            target_user_ids=[user.id],
                            target_customer_ids=[customer.id],
                            display_frequency="once",
                        )
                        crud_system_notification.create(db, obj_in=notif, user_id=1)
                    log_action(
                        db, None, audit_type, "IssuedLGRecord", lg.id,
                        {"lg_ref": lg.lg_ref_number, "days_left": days_left},
                        customer.id
                    )

        except Exception as e:
            db.rollback()
            logger.error(f"Error in issuance expiry reminders for customer {customer.id}: {e}", exc_info=True)
        finally:
            db.commit()

    logger.info("--- FINISHED: Issuance LG Expiry Reminders ---")


# ==============================================================================
# A3: REFERENCE / CONTRACT EXPIRY CHECK
# ==============================================================================

async def run_daily_reference_expiry_check(db: Session):
    """
    A3: Checks if any Issued LG's expiry date exceeds its originating
    request's reference_end_date (contract validity). If so, flags it.
    Also sends reminder when a reference (contract) is about to expire.
    """
    from app.models.models_issuance import IssuedLGRecord, IssuanceRequest
    logger.info("--- START: Reference Expiry Check ---")
    current_date_only = date.today()

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()

    for customer in customers:
        try:
            reminder_days = _get_int_config(db, customer.id, GlobalConfigKey.REFERENCE_EXPIRY_REMINDER_DAYS, 30)

            # Find all active issued LGs with a linked request that has a reference_end_date
            lgs_with_ref = db.query(IssuedLGRecord).join(
                IssuanceRequest, IssuedLGRecord.request_id == IssuanceRequest.id
            ).filter(
                IssuedLGRecord.customer_id == customer.id,
                IssuedLGRecord.status == "ACTIVE",
                IssuanceRequest.reference_end_date != None
            ).options(
                selectinload(IssuedLGRecord.customer),
                selectinload(IssuedLGRecord.currency),
            ).all()

            for lg in lgs_with_ref:
                # Get the originating request's reference_end_date
                request = db.query(IssuanceRequest).filter(IssuanceRequest.id == lg.request_id).first()
                if not request or not request.reference_end_date:
                    continue

                ref_end = request.reference_end_date
                lg_expiry = lg.expiry_date.date() if hasattr(lg.expiry_date, 'date') and callable(lg.expiry_date.date) else lg.expiry_date

                # Flag LGs that extend beyond reference validity
                if lg_expiry and lg_expiry > ref_end:
                    if lg.reference_validity_flag != "EXCEEDED":
                        lg.reference_validity_flag = "EXCEEDED"
                        db.add(lg)
                        log_action(
                            db, None, AUDIT_ACTION_TYPE_LG_REFERENCE_VALIDITY_FLAGGED,
                            "IssuedLGRecord", lg.id,
                            {"lg_ref": lg.lg_ref_number, "lg_expiry": str(lg_expiry),
                             "reference_end": str(ref_end), "reference_type": request.reference_type},
                            customer.id
                        )
                        logger.info(f" -> Flagged LG {lg.lg_ref_number}: expiry {lg_expiry} > reference end {ref_end}")
                else:
                    if lg.reference_validity_flag == "EXCEEDED":
                        lg.reference_validity_flag = "VALID"
                        db.add(lg)

                # Reference expiry reminder
                if ref_end >= current_date_only:
                    days_to_ref_expiry = (ref_end - current_date_only).days
                    if days_to_ref_expiry <= reminder_days:
                        # Anti-spam: check if already sent today
                        last_ref_reminder = db.query(models.AuditLog).filter(
                            models.AuditLog.entity_id == lg.id,
                            models.AuditLog.entity_type == "IssuedLGRecord",
                            models.AuditLog.action_type == AUDIT_ACTION_TYPE_REFERENCE_EXPIRY_REMINDER
                        ).order_by(models.AuditLog.timestamp.desc()).first()

                        send_ref_reminder = False
                        if not last_ref_reminder:
                            send_ref_reminder = True
                        else:
                            last_date = last_ref_reminder.timestamp.date() if hasattr(last_ref_reminder.timestamp, 'date') else last_ref_reminder.timestamp
                            if (current_date_only - last_date).days >= 7:
                                send_ref_reminder = True

                        if send_ref_reminder:
                            start_dt = datetime.now() - timedelta(days=1)
                            end_dt = datetime.now() + timedelta(days=14)
                            users = db.query(models.User).filter(
                                models.User.customer_id == customer.id,
                                models.User.is_deleted == False,
                                models.User.role.in_([models.UserRole.END_USER, models.UserRole.CORPORATE_ADMIN])
                            ).all()
                            for user in users:
                                user_role_path = "corporate-admin" if user.role == models.UserRole.CORPORATE_ADMIN else "end-user"
                                notif = SystemNotificationCreate(
                                    content=f"{request.reference_type or 'Reference'} '{request.reference_number}' expires in {days_to_ref_expiry} days. LG {lg.lg_ref_number} is linked to it.",
                                    notification_type="REFERENCE_EXPIRY",
                                    link=f"/{user_role_path}/issuance/issued-lgs",
                                    start_date=start_dt,
                                    end_date=end_dt,
                                    target_user_ids=[user.id],
                                    target_customer_ids=[customer.id],
                                    display_frequency="once",
                                )
                                crud_system_notification.create(db, obj_in=notif, user_id=1)
                            log_action(
                                db, None, AUDIT_ACTION_TYPE_REFERENCE_EXPIRY_REMINDER,
                                "IssuedLGRecord", lg.id,
                                {"lg_ref": lg.lg_ref_number, "ref_number": request.reference_number,
                                 "days_to_ref_expiry": days_to_ref_expiry},
                                customer.id
                            )

        except Exception as e:
            db.rollback()
            logger.error(f"Error in reference expiry check for customer {customer.id}: {e}", exc_info=True)
        finally:
            db.commit()

    logger.info("--- FINISHED: Reference Expiry Check ---")


# ==============================================================================
# A7: FACILITY UTILIZATION ALERTS
# ==============================================================================

async def run_daily_facility_utilization_alerts(db: Session):
    """
    A7: Sends notifications when facility utilization reaches 80%, 90%, or 100%.
    Anti-spam: only sends once per threshold crossing (tracked via AuditLog).
    """
    from app.models.models_issuance import IssuanceFacility, IssuanceFacilitySubLimit, IssuanceExposureEntry
    logger.info("--- START: Facility Utilization Alerts ---")

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()

    for customer in customers:
        try:
            # Get threshold configs (boolean toggles, all default to True)
            alert_80 = _get_bool_config(db, customer.id, GlobalConfigKey.FACILITY_UTILIZATION_ALERT_THRESHOLD_80, True)
            alert_90 = _get_bool_config(db, customer.id, GlobalConfigKey.FACILITY_UTILIZATION_ALERT_THRESHOLD_90, True)
            alert_100 = _get_bool_config(db, customer.id, GlobalConfigKey.FACILITY_UTILIZATION_ALERT_THRESHOLD_100, True)

            facilities = db.query(IssuanceFacility).filter(
                IssuanceFacility.customer_id == customer.id,
                IssuanceFacility.status == "ACTIVE",
                IssuanceFacility.is_deleted == False
            ).options(
                selectinload(IssuanceFacility.sub_limits),
                selectinload(IssuanceFacility.bank),
                selectinload(IssuanceFacility.currency),
            ).all()

            for facility in facilities:
                # Calculate total utilization across all sub-limits
                total_utilized = db.query(
                    func.coalesce(func.sum(IssuanceExposureEntry.facility_equivalent_delta), 0)
                ).filter(
                    IssuanceExposureEntry.facility_id == facility.id,
                    IssuanceExposureEntry.is_active == True
                ).scalar()

                total_limit = float(facility.total_limit_amount) if facility.total_limit_amount else 0
                if total_limit <= 0:
                    continue

                utilization_pct = (float(total_utilized) / total_limit) * 100

                # --- Facility-level threshold alerts ---
                def _check_and_alert(entity_id, entity_type, entity_name, util_pct, limit_val, utilized_val, link_path):
                    thresholds = []
                    if alert_100 and util_pct >= 100:
                        thresholds.append(100)
                    elif alert_90 and util_pct >= 90:
                        thresholds.append(90)
                    elif alert_80 and util_pct >= 80:
                        thresholds.append(80)

                    for threshold in thresholds:
                        already_sent = db.query(models.AuditLog).filter(
                            models.AuditLog.entity_id == entity_id,
                            models.AuditLog.entity_type == entity_type,
                            models.AuditLog.action_type == AUDIT_ACTION_TYPE_FACILITY_UTILIZATION_ALERT,
                            models.AuditLog.details["threshold"].astext == str(threshold)
                        ).first()

                        if already_sent:
                            continue

                        logger.info(f" -> {entity_type} id={entity_id} at {util_pct:.1f}% — alerting at {threshold}%")

                        start_dt = datetime.now() - timedelta(days=1)
                        end_dt = datetime.now() + timedelta(days=7)
                        users = db.query(models.User).filter(
                            models.User.customer_id == customer.id,
                            models.User.is_deleted == False,
                            models.User.role.in_([models.UserRole.END_USER, models.UserRole.CORPORATE_ADMIN])
                        ).all()
                        severity = "CRITICAL" if threshold == 100 else "WARNING"
                        for user in users:
                            user_fac_link = (
                                link_path
                                if user.role == models.UserRole.CORPORATE_ADMIN
                                else "/end-user/issuance/requests"
                            )
                            notif = SystemNotificationCreate(
                                content=f"{severity}: {entity_type.replace('Issuance', '')} '{entity_name}' ({facility.bank.name if facility.bank else 'N/A'}) is at {util_pct:.1f}% utilization (threshold: {threshold}%).",
                                notification_type="FACILITY_UTILIZATION",
                                link=user_fac_link,
                                start_date=start_dt,
                                end_date=end_dt,
                                target_user_ids=[user.id],
                                target_customer_ids=[customer.id],
                                display_frequency="once",
                            )
                            crud_system_notification.create(db, obj_in=notif, user_id=1)

                        log_action(
                            db, None, AUDIT_ACTION_TYPE_FACILITY_UTILIZATION_ALERT,
                            entity_type, entity_id,
                            {"name": entity_name, "threshold": threshold,
                             "utilization_pct": round(util_pct, 2),
                             "utilized": float(utilized_val), "limit": float(limit_val)},
                            customer.id
                        )

                # Check facility-level thresholds
                _check_and_alert(
                    facility.id, "IssuanceFacility", facility.facility_name,
                    utilization_pct, total_limit, total_utilized,
                    "/corporate-admin/issuance/facilities"
                )

                # --- Sub-limit level threshold alerts ---
                for sub in facility.sub_limits:
                    sub_limit_val = float(sub.limit_amount) if sub.limit_amount else 0
                    if sub_limit_val <= 0:
                        continue
                    sub_utilized = db.query(
                        func.coalesce(func.sum(IssuanceExposureEntry.facility_equivalent_delta), 0)
                    ).filter(
                        IssuanceExposureEntry.sub_limit_id == sub.id,
                        IssuanceExposureEntry.is_active == True
                    ).scalar()
                    sub_util_pct = (float(sub_utilized) / sub_limit_val) * 100
                    _check_and_alert(
                        sub.id, "IssuanceFacilitySubLimit", sub.limit_name,
                        sub_util_pct, sub_limit_val, sub_utilized,
                        "/corporate-admin/issuance/facilities"
                    )

                # --- Facility review date / expiry date approaching alerts ---
                today = date.today()
                alert_window = timedelta(days=7)

                dates_to_check = []
                if facility.review_date and facility.review_required_flag:
                    dates_to_check.append(("review_date", facility.review_date, "Review Date"))
                if facility.expiry_date:
                    dates_to_check.append(("expiry_date", facility.expiry_date, "Expiry Date"))

                for date_key, date_val, date_label in dates_to_check:
                    days_until = (date_val - today).days
                    if 0 <= days_until <= 7:
                        # Anti-spam: check if already alerted for this specific date
                        already_alerted = db.query(models.AuditLog).filter(
                            models.AuditLog.entity_id == facility.id,
                            models.AuditLog.entity_type == "IssuanceFacility",
                            models.AuditLog.action_type == AUDIT_ACTION_TYPE_FACILITY_EXPIRY_ALERT,
                            models.AuditLog.details["date_key"].astext == date_key,
                            models.AuditLog.details["target_date"].astext == str(date_val),
                        ).first()

                        if already_alerted:
                            continue

                        severity = "CRITICAL" if days_until <= 2 else "WARNING"
                        days_text = "today" if days_until == 0 else f"in {days_until} day{'s' if days_until != 1 else ''}"
                        bank_name = facility.bank.name if facility.bank else "N/A"
                        msg = (f"{severity}: Facility '{facility.facility_name}' ({bank_name}) "
                               f"{date_label} is {days_text} ({date_val.strftime('%d %b %Y')}).")

                        logger.info(f" -> Facility id={facility.id} {date_label} approaching: {days_until} days")

                        start_dt = datetime.now() - timedelta(days=1)
                        end_dt = datetime.now() + timedelta(days=max(days_until, 1) + 1)
                        users = db.query(models.User).filter(
                            models.User.customer_id == customer.id,
                            models.User.is_deleted == False,
                            models.User.role.in_([models.UserRole.END_USER, models.UserRole.CORPORATE_ADMIN])
                        ).all()

                        for user in users:
                            exp_link = (
                                "/corporate-admin/issuance/facilities"
                                if user.role == models.UserRole.CORPORATE_ADMIN
                                else "/end-user/issuance/requests"
                            )
                            notif = SystemNotificationCreate(
                                content=msg,
                                notification_type="FACILITY_EXPIRY",
                                link=exp_link,
                                start_date=start_dt,
                                end_date=end_dt,
                                target_user_ids=[user.id],
                                target_customer_ids=[customer.id],
                                display_frequency="once",
                            )
                            crud_system_notification.create(db, obj_in=notif, user_id=1)

                        log_action(
                            db, None, AUDIT_ACTION_TYPE_FACILITY_EXPIRY_ALERT,
                            "IssuanceFacility", facility.id,
                            {"name": facility.facility_name, "date_key": date_key,
                             "target_date": str(date_val), "days_until": days_until},
                            customer.id
                        )

        except Exception as e:
            db.rollback()
            logger.error(f"Error in facility utilization alerts for customer {customer.id}: {e}", exc_info=True)
        finally:
            db.commit()

    logger.info("--- FINISHED: Facility Utilization Alerts ---")


# ==============================================================================
# 12. DAILY SLA BREACH ALERTS (Issuance requests delivered to bank but unfulfilled)
# ==============================================================================

async def run_daily_sla_breach_alerts(db: Session):
    """
    Checks for IssuedLGRecords that have been delivered to the bank
    (status=DELIVERED_TO_BANK) but have no bank_reply_type yet.
    If elapsed days since delivery exceed the facility's sla_agreement_days,
    sends email + in-app notification to end users and corporate admins.
    """
    logger.info("--- STARTING: Daily SLA Breach Alerts ---")

    try:
        from app.models.models_issuance import (
            IssuedLGRecord, IssuanceRequest,
            IssuanceFacility, IssuanceFacilitySubLimit,
        )

        today = date.today()

        # Get all LGs delivered to bank but awaiting reply
        pending_lgs = db.query(IssuedLGRecord).filter(
            IssuedLGRecord.status == "DELIVERED_TO_BANK",
            IssuedLGRecord.bank_reply_type == None,
            IssuedLGRecord.delivery_date != None,
        ).all()

        logger.info(f"SLA check: {len(pending_lgs)} LGs pending bank reply")

        # Group by customer
        customer_breaches = {}
        for lg in pending_lgs:
            elapsed_days = (today - lg.delivery_date).days

            # Get facility SLA
            sla_days = 7  # Default fallback
            if lg.request_id:
                request = db.query(IssuanceRequest).get(lg.request_id)
                if request and request.selected_sub_limit_id:
                    sub_limit = db.query(IssuanceFacilitySubLimit).get(request.selected_sub_limit_id)
                    if sub_limit:
                        facility = db.query(IssuanceFacility).get(sub_limit.facility_id)
                        if facility and facility.sla_agreement_days:
                            sla_days = facility.sla_agreement_days

            if elapsed_days > sla_days:
                cust_id = lg.customer_id
                if cust_id not in customer_breaches:
                    customer_breaches[cust_id] = []
                customer_breaches[cust_id].append({
                    "lg": lg,
                    "sla_days": sla_days,
                    "elapsed_days": elapsed_days,
                    "ref": lg.lg_ref_number,
                })

        logger.info(f"SLA breaches detected for {len(customer_breaches)} customers")

        # Process each customer's breaches
        for cust_id, breaches in customer_breaches.items():
            try:
                customer = db.query(models.Customer).get(cust_id)
                if not customer:
                    continue

                email_settings, _ = get_customer_email_settings(db, cust_id)

                # Build recipient list (end users + corporate admins)
                recipients = db.query(models.User).filter(
                    models.User.customer_id == cust_id,
                    models.User.role.in_([UserRole.END_USER, UserRole.CORPORATE_ADMIN]),
                    models.User.is_deleted == False,
                ).all()

                recipient_emails = [u.email for u in recipients if u.email]
                recipient_ids = [u.id for u in recipients]

                if not recipient_emails:
                    continue

                # Build email body
                lg_rows = "".join([
                    f"<tr style='border-bottom: 1px solid #e2e8f0;'><td style='padding:10px 12px; font-weight:600;'>{b['ref']}</td>"
                    f"<td style='padding:10px 12px; text-align:center;'>{b['sla_days']}</td>"
                    f"<td style='padding:10px 12px; text-align:center; color:#dc2626; font-weight:700;'>{b['elapsed_days']}d</td></tr>"
                    for b in breaches
                ])

                cust = db.query(models.Customer).filter(models.Customer.id == cust_id).first()
                cust_name = cust.name if cust else "Grow Treasury"
                subject = f"SLA Breach Alert · {len(breaches)} LG(s) Awaiting Bank Response"
                
                table_html = f"""
                <table style="width:100%; border-collapse:collapse; text-align:left;">
                    <thead>
                        <tr style="background:#f8fafc; border-bottom:2px solid #e2e8f0;">
                            <th style="padding:10px 12px; font-size:12px; font-weight:700; color:#475569;">LG Reference</th>
                            <th style="padding:10px 12px; font-size:12px; font-weight:700; color:#475569; text-align:center;">SLA (days)</th>
                            <th style="padding:10px 12px; font-size:12px; font-weight:700; color:#dc2626; text-align:center;">Elapsed</th>
                        </tr>
                    </thead>
                    <tbody>{lg_rows}</tbody>
                </table>
                """

                body = build_alert_email_html(
                    customer_name=cust_name,
                    title="⚠️ SLA Breach Alert",
                    alert_type="critical",
                    message=f"The following LG issuance request(s) have exceeded the agreed SLA with the bank and are still pending a response. Please follow up with the respective bank(s).",
                    details_table_html=table_html,
                    cta_text="Review Pending Requests",
                    cta_url=f"{get_frontend_base_url()}/issuance/requests"
                )

                await send_email(db, recipient_emails, subject, body, {}, email_settings)


                # In-App Notifications
                for user_id in recipient_ids:
                    u_obj = db.query(models.User).filter(models.User.id == user_id).first()
                    u_role_path = "corporate-admin" if u_obj and u_obj.role == UserRole.CORPORATE_ADMIN else "end-user"
                    for b in breaches:
                        start_dt = datetime.now()
                        end_dt = start_dt + timedelta(days=1)
                        notif = SystemNotificationCreate(
                            content=f"⚠️ SLA Breach: {b['ref']} — Bank has not responded for {b['elapsed_days']} days (SLA: {b['sla_days']} days). Please follow up.",
                            notification_type="SLA_BREACH",
                            link=f"/{u_role_path}/issuance/issued-lgs",
                            start_date=start_dt,
                            end_date=end_dt,
                            target_user_ids=[user_id],
                            target_customer_ids=[cust_id],
                            display_frequency="once",
                        )
                        crud_system_notification.create(db, obj_in=notif, user_id=1)

                # Log audit action
                log_action(
                    db, None, "ISSUANCE_SLA_BREACH_ALERT",
                    "IssuedLGRecord", None,
                    {"customer_id": cust_id, "breach_count": len(breaches),
                     "lg_refs": [b["ref"] for b in breaches]},
                    cust_id
                )
                db.commit()

                logger.info(f"SLA breach alert sent for customer {cust_id}: {len(breaches)} LG(s)")

            except Exception as e:
                db.rollback()
                logger.error(f"Error sending SLA breach alert for customer {cust_id}: {e}", exc_info=True)

    except Exception as e:
        logger.error(f"Fatal error in SLA breach alerts: {e}", exc_info=True)

    logger.info("--- FINISHED: Daily SLA Breach Alerts ---")


# ==============================================================================
# C6: RESERVATION TTL & AUTO-EXPIRY
# ==============================================================================

async def run_daily_reservation_ttl_check(db_param: Session = None):
    """
    C6: Checks facility reservations against TTL configuration.
    - Sends reminders at 50% and 80% of TTL
    - Auto-releases expired reservations (> TTL days old)
    - Notifies requestor + corp admin via email and in-app notification
    
    Default TTL: 14 days (configurable per customer via CustomerFormConfiguration.reservation_ttl_days)
    """
    from app.models.models_issuance import (
        IssuanceRequest, IssuanceExposureEntry, CustomerFormConfiguration
    )

    db = db_param or SessionLocal()
    logger.info("--- START: Reservation TTL Check ---")

    DEFAULT_TTL_DAYS = 14
    today = date.today()

    try:
        customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()

        for customer in customers:
            try:
                # Get customer TTL config (CustomerConfiguration override -> CustomerFormConfiguration -> GlobalConfiguration default -> 14)
                ttl_cfg_obj = crud_customer_configuration.get_customer_config_or_global_fallback(
                    db, customer.id, GlobalConfigKey.RESERVATION_TTL_DAYS
                )
                config = db.query(CustomerFormConfiguration).filter(
                    CustomerFormConfiguration.customer_id == customer.id
                ).first()
                form_ttl = getattr(config, 'reservation_ttl_days', None)
                if ttl_cfg_obj and ttl_cfg_obj.get('configured_value') is not None:
                    ttl_days = _get_int_config(db, customer.id, GlobalConfigKey.RESERVATION_TTL_DAYS, DEFAULT_TTL_DAYS)
                elif form_ttl:
                    ttl_days = int(form_ttl)
                else:
                    ttl_days = _get_int_config(db, customer.id, GlobalConfigKey.RESERVATION_TTL_DAYS, DEFAULT_TTL_DAYS)

                # Find all FACILITY_RESERVED requests for this customer
                reserved_requests = db.query(IssuanceRequest).filter(
                    IssuanceRequest.customer_id == customer.id,
                    IssuanceRequest.status == "FACILITY_RESERVED",
                ).all()

                for request in reserved_requests:
                    try:
                        # Find the reservation exposure entry
                        reservation = db.query(IssuanceExposureEntry).filter(
                            IssuanceExposureEntry.request_id == request.id,
                            IssuanceExposureEntry.entry_type == "RESERVATION",
                            IssuanceExposureEntry.is_active == True,
                        ).first()

                        if not reservation or not reservation.effective_date:
                            continue

                        days_since = (today - reservation.effective_date).days
                        ttl_50 = int(ttl_days * 0.5)
                        ttl_80 = int(ttl_days * 0.8)

                        # Track notification status on the request
                        notif_status = (request.metadata_json or {}).get("reservation_ttl_status", "NONE")

                        if days_since >= ttl_days:
                            # AUTO-RELEASE
                            reservation.is_active = False
                            db.add(reservation)

                            request.status = "APPROVED_INTERNAL"
                            request.selected_sub_limit_id = None
                            meta = request.metadata_json or {}
                            meta["reservation_ttl_status"] = "AUTO_RELEASED"
                            meta["auto_released_at"] = str(datetime.utcnow())
                            meta["auto_released_days"] = days_since
                            request.metadata_json = meta
                            db.add(request)

                            # Notify via in-app notification
                            await _send_reservation_notification(
                                db, customer, request,
                                f"⏰ Reservation auto-released for request #{request.id} "
                                f"({request.lg_ref_number or 'N/A'}) after {days_since} days. "
                                f"Please re-select a facility to proceed.",
                                "RESERVATION_AUTO_RELEASE"
                            )

                            log_action(
                                db, None, "RESERVATION_AUTO_RELEASED",
                                "IssuanceRequest", request.id,
                                {"days_since": days_since, "ttl_days": ttl_days},
                                customer.id
                            )

                            logger.info(f"Auto-released reservation for request {request.id} (age: {days_since}d, TTL: {ttl_days}d)")

                        elif days_since >= ttl_80 and notif_status in ["NONE", "REMINDER_50"]:
                            # 80% TTL REMINDER
                            remaining = ttl_days - days_since
                            await _send_reservation_notification(
                                db, customer, request,
                                f"⚠️ Reservation for request #{request.id} ({request.lg_ref_number or 'N/A'}) "
                                f"will auto-expire in {remaining} day(s). Please issue or cancel.",
                                "RESERVATION_TTL_WARNING"
                            )
                            meta = request.metadata_json or {}
                            meta["reservation_ttl_status"] = "REMINDER_80"
                            request.metadata_json = meta
                            db.add(request)

                        elif days_since >= ttl_50 and notif_status == "NONE":
                            # 50% TTL REMINDER
                            remaining = ttl_days - days_since
                            await _send_reservation_notification(
                                db, customer, request,
                                f"ℹ️ Reservation for request #{request.id} ({request.lg_ref_number or 'N/A'}) "
                                f"has been held for {days_since} days. {remaining} day(s) until auto-release.",
                                "RESERVATION_TTL_REMINDER"
                            )
                            meta = request.metadata_json or {}
                            meta["reservation_ttl_status"] = "REMINDER_50"
                            request.metadata_json = meta
                            db.add(request)

                    except Exception as req_err:
                        logger.error(f"Error processing reservation TTL for request {request.id}: {req_err}")

                db.commit()

            except Exception as cust_err:
                db.rollback()
                logger.error(f"Error in reservation TTL for customer {customer.id}: {cust_err}", exc_info=True)

    except Exception as e:
        logger.error(f"Fatal error in reservation TTL check: {e}", exc_info=True)
    finally:
        if not db_param:
            db.close()

    logger.info("--- FINISHED: Reservation TTL Check ---")


async def _send_reservation_notification(
    db: Session, customer, request, message: str, notif_type: str
):
    """
    Sends both an in-app notification and email to the requestor + corp admins
    about reservation TTL events.
    """
    # Collect recipients
    recipient_ids = []
    to_emails = []

    # Requestor
    if request.requestor_user_id:
        requestor = db.query(models.User).filter(models.User.id == request.requestor_user_id).first()
        if requestor and not requestor.is_deleted:
            recipient_ids.append(requestor.id)
            if requestor.email:
                to_emails.append(requestor.email)

    # Corp admins
    admins = db.query(models.User).filter(
        models.User.customer_id == customer.id,
        models.User.role == "corporate_admin",
        models.User.is_deleted == False
    ).all()
    for admin in admins:
        if admin.id not in recipient_ids:
            recipient_ids.append(admin.id)
        if admin.email and admin.email not in to_emails:
            to_emails.append(admin.email)

    # In-app notification
    for uid in recipient_ids:
        try:
            notif = SystemNotificationCreate(
                content=message,
                notification_type=notif_type,
                link="/corporate-admin/issuance/requests",
                start_date=datetime.now() - timedelta(days=1),
                end_date=datetime.now() + timedelta(days=7),
                target_user_ids=[uid],
                target_customer_ids=[customer.id],
                display_frequency="once",
            )
            crud_system_notification.create(db, obj_in=notif, user_id=1)
        except Exception as e:
            logger.error(f"Failed to create reservation notification for user {uid}: {e}")

    # Email notification
    if to_emails:
        try:
            email_settings, _ = get_customer_email_settings(db, customer.id)
            cc_emails = _get_common_cc_emails(db, customer.id)
            email_body_html = build_alert_email_html(
                customer_name=customer.name,
                title=f"📌 Reservation Alert: {request.lg_ref_number or f'Request #{request.id}'}",
                alert_type="warning",
                message=message,
                cta_text="View Request Details",
                cta_url=f"{get_frontend_base_url()}/corporate-admin/issuance/requests",
                recipient_name="Treasury User"
            )

            await send_email(
                db=db,
                to_emails=to_emails,
                cc_emails=cc_emails,
                subject_template=f"Reservation Alert: {request.lg_ref_number or f'Request #{request.id}'}",
                body_template=email_body_html,
                template_data={},
                email_settings=email_settings,
                sender_name=customer.name,
            )

        except Exception as e:
            logger.error(f"Failed to send reservation email: {e}")


# ==============================================================================
# F2: MAINTENANCE DELIVERY REMINDERS & ESCALATION
# ==============================================================================

async def run_daily_maintenance_delivery_reminders(db: Session):
    """
    F2: Checks for maintenance actions with instruction_status='Instruction Issued'
    that haven't been delivered to the bank yet.
    
    Reuses the same reminder/escalation config as custody print reminders:
      - DAYS_FOR_FIRST_PRINT_REMINDER (default 2): send first reminder
      - DAYS_FOR_PRINT_ESCALATION (default 5): escalate to Corp Admin
    
    Consolidates pending delivery letters per initiator/admin into a single daily digest email.
    """
    logger.info("Running daily maintenance delivery reminders...")

    from app.models.models_issuance import IssuanceMaintenanceAction, IssuedLGRecord

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()
    if not customers:
        return

    EEST = pytz.timezone('Africa/Cairo')
    current_time = datetime.now(EEST)

    for customer in customers:
        try:
            # 1. Get reminder/escalation config (reuse custody config keys)
            d_remind = _get_int_config(db, customer.id, GlobalConfigKey.DAYS_FOR_FIRST_PRINT_REMINDER, 2)
            d_escalate = _get_int_config(db, customer.id, GlobalConfigKey.DAYS_FOR_PRINT_ESCALATION, 5)

            if not (0 < d_remind < d_escalate):
                continue

            # 2. Find maintenance actions with issued letters not yet delivered
            pending_actions = db.query(IssuanceMaintenanceAction).filter(
                IssuanceMaintenanceAction.instruction_status == "Instruction Issued",
                IssuanceMaintenanceAction.status == "EXECUTED",
                IssuanceMaintenanceAction.is_deleted == False,
            ).join(
                IssuedLGRecord,
                IssuedLGRecord.id == IssuanceMaintenanceAction.issued_lg_id
            ).filter(
                IssuedLGRecord.customer_id == customer.id,
            ).options(
                selectinload(IssuanceMaintenanceAction.issued_lg),
            ).all()

            # Group eligible actions by initiator user ID
            initiator_batches = {}

            for action in pending_actions:
                created_at = action.updated_at or action.created_at
                if not created_at:
                    continue
                
                if isinstance(created_at, date) and not isinstance(created_at, datetime):
                    created_at = datetime.combine(created_at, datetime.min.time())
                if created_at.tzinfo is None:
                    created_at = created_at.replace(tzinfo=EEST)
                else:
                    created_at = created_at.astimezone(EEST)

                days_old = (current_time - created_at).days

                # Check notification status (tracked in action_data JSONB)
                action_data = action.action_data or {}
                notif_status = action_data.get("delivery_notification_status", "NONE")

                # Determine action mode
                action_mode = None
                if days_old >= d_escalate and notif_status in ["REMINDER_SENT", "NONE"]:
                    action_mode = "ESCALATE"
                elif days_old >= d_remind and notif_status == "NONE":
                    action_mode = "REMIND"

                if not action_mode:
                    continue

                is_escalation = (action_mode == "ESCALATE")

                lg = action.issued_lg or db.query(IssuedLGRecord).filter(IssuedLGRecord.id == action.issued_lg_id).first()
                if not lg:
                    continue

                initiator_id = action.initiated_by_user_id or 0
                if initiator_id not in initiator_batches:
                    initiator_batches[initiator_id] = []

                initiator_batches[initiator_id].append({
                    "action": action,
                    "lg": lg,
                    "days_old": days_old,
                    "action_mode": action_mode,
                    "is_escalation": is_escalation,
                })

            if not initiator_batches:
                continue

            email_settings, _ = get_customer_email_settings(db, customer.id)
            common_cc_emails = _get_common_cc_emails(db, customer.id)

            # Get Corporate Admins for escalation CC
            admins = db.query(models.User).filter(
                models.User.customer_id == customer.id,
                models.User.role == UserRole.CORPORATE_ADMIN,
                models.User.is_deleted == False,
            ).all()
            admin_emails = [a.email for a in admins if a.email]

            for initiator_id, items in initiator_batches.items():
                initiator = db.query(models.User).filter(models.User.id == initiator_id).first() if initiator_id else None
                to_emails = [initiator.email] if initiator and initiator.email else []
                
                # If no initiator email found, fallback to corporate admins
                if not to_emails:
                    to_emails = list(admin_emails)

                if not to_emails:
                    continue

                has_escalation = any(item["is_escalation"] for item in items)
                cc_emails = list(common_cc_emails)
                if has_escalation:
                    cc_emails.extend(admin_emails)
                cc_emails = [e for e in set(cc_emails) if e not in to_emails]

                # Build Consolidated Table Rows
                rows = []
                for item in items:
                    act = item["action"]
                    lg = item["lg"]
                    days_old = item["days_old"]
                    is_esc = item["is_escalation"]
                    lg_ref = lg.lg_ref_number or lg.bank_lg_number or f"LG #{lg.id}"
                    action_label = act.action_type.replace("_", " ").title()
                    serial = act.letter_serial_number or f"Action #{act.id}"
                    badge_color = "#dc2626" if is_esc else "#d97706"
                    badge_bg = "#fef2f2" if is_esc else "#fffbeb"
                    status_text = "⚠️ Escalated" if is_esc else "📋 Reminder"

                    rows.append(f"""
                        <tr style="border-bottom: 1px solid #e2e8f0;">
                            <td style="padding: 10px 12px; font-weight: 600; color: #0f172a;">{lg_ref}</td>
                            <td style="padding: 10px 12px; color: #334155;">{action_label}</td>
                            <td style="padding: 10px 12px; color: #64748b; font-family: monospace;">{serial}</td>
                            <td style="padding: 10px 12px; text-align: center;">
                                <span style="background: {badge_bg}; color: {badge_color}; font-size: 11px; font-weight: 700; padding: 3px 8px; border-radius: 9999px; display: inline-block;">
                                    {days_old} days ({status_text})
                                </span>
                            </td>
                        </tr>
                    """)

                table_html = f"""
                    <table style="width:100%; border-collapse: collapse; font-family: sans-serif; font-size: 13px; text-align: left; background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden;">
                        <thead>
                            <tr style="background-color: #f8fafc; color: #475569; font-weight: 600; text-transform: uppercase; font-size: 11px; letter-spacing: 0.05em; border-bottom: 2px solid #e2e8f0;">
                                <th style="padding: 10px 12px;">LG Reference</th>
                                <th style="padding: 10px 12px;">Action Type</th>
                                <th style="padding: 10px 12px;">Serial Number</th>
                                <th style="padding: 10px 12px; text-align: center;">Days Pending Delivery</th>
                            </tr>
                        </thead>
                        <tbody>{"".join(rows)}</tbody>
                    </table>
                """

                alert_type = "critical" if has_escalation else "warning"
                title_text = f"⚠️ Action Required: {len(items)} Maintenance Letter(s) Pending Delivery"
                subject = f"{'ESCALATION' if has_escalation else 'REMINDER'}: {len(items)} Maintenance Letter(s) Pending Bank Delivery — {customer.name}"
                recipient_name = initiator.email.split('@')[0] if initiator and initiator.email else "Corporate Administrator"

                body = build_alert_email_html(
                    customer_name=customer.name,
                    title=title_text,
                    alert_type=alert_type,
                    message=f"The following {len(items)} maintenance letter(s) were generated but have not yet been marked as delivered to the bank. Please print and deliver the letter(s) to the bank, then update the delivery status in the system.",
                    details_table_html=table_html,
                    cta_text="View Issued LGs",
                    cta_url=f"{get_frontend_base_url()}/corporate-admin/issuance/issued-lgs",
                    recipient_name=recipient_name
                )

                sent = await send_email(
                    db=db, to_emails=to_emails, cc_emails=cc_emails,
                    subject_template=subject, body_template=body, template_data={},
                    email_settings=email_settings, sender_name=customer.name
                )

                if sent:
                    for item in items:
                        act = item["action"]
                        lg = item["lg"]
                        days_old = item["days_old"]
                        is_esc = item["is_escalation"]
                        action_label = act.action_type.replace("_", " ").title()
                        lg_ref = lg.lg_ref_number or lg.bank_lg_number or f"LG #{lg.id}"

                        action_data = act.action_data or {}
                        action_data["delivery_notification_status"] = (
                            "ESCALATION_SENT" if is_esc else "REMINDER_SENT"
                        )
                        act.action_data = dict(action_data)
                        db.add(act)

                        # In-app notification
                        target_uids = [initiator_id] if initiator_id else []
                        if is_esc:
                            target_uids.extend([a.id for a in admins])
                        target_uids = list(set(uid for uid in target_uids if uid))

                        for uid in target_uids:
                            try:
                                notif = SystemNotificationCreate(
                                    content=f"{'⚠️ Escalation' if is_esc else '📋 Reminder'}: "
                                            f"{action_label} letter for {lg_ref} not delivered ({days_old} days).",
                                    notification_type="MAINTENANCE_DELIVERY_REMINDER",
                                    start_date=datetime.now(),
                                    end_date=datetime.now() + timedelta(days=3),
                                    target_user_ids=[uid],
                                    target_customer_ids=[customer.id],
                                    display_frequency="once",
                                )
                                crud_system_notification.create(db, obj_in=notif, user_id=1)
                            except Exception as notif_err:
                                logger.debug(f"In-app notification skipped: {notif_err}")

                        log_action(db, None,
                            f"MAINTENANCE_DELIVERY_{'ESCALATION' if is_esc else 'REMINDER'}_SENT",
                            "IssuanceMaintenanceAction", act.id,
                            {"days_overdue": days_old, "recipients": to_emails + cc_emails, "batch_total": len(items)},
                            customer.id
                        )
                    db.flush()
                else:
                    logger.error(f"Failed to send consolidated maintenance delivery reminders to {to_emails} for customer {customer.id}")

        except Exception as e:
            db.rollback()
            logger.error(f"Error in maintenance delivery reminders for customer {customer.id}: {e}", exc_info=True)

    logger.info("Maintenance delivery reminders task completed.")


# ──────────────────────────────────────────────────────────────────────────────
# G5: DELAYED RECONCILIATION REMINDERS
# ──────────────────────────────────────────────────────────────────────────────

async def run_daily_reconciliation_reminders(db: Session):
    """
    G5: Checks for banks that haven't been reconciled for too long.

    For each customer+bank with live LGs, checks the most recent COMPLETED
    ReconciliationSession. If none exists or last one exceeds the threshold,
    notifies Corp Admin.

    Reuses config key: DAYS_FOR_RECONCILIATION_REMINDER (default: 60).
    """
    logger.info("Running daily reconciliation reminders...")

    from app.models.models_issuance import ReconciliationSession, IssuedLGRecord

    EEST = pytz.timezone('Africa/Cairo')
    current_time = datetime.now(EEST)

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()
    if not customers:
        return

    for customer in customers:
        try:
            # 1. Get threshold from config
            d_threshold = _get_int_config(
                db, customer.id,
                GlobalConfigKey.DAYS_FOR_RECONCILIATION_REMINDER, 60
            )
            if d_threshold <= 0:
                continue

            # 2. Find distinct banks with live LGs for this customer
            live_statuses = [
                "ACTIVE", "LG_ISSUED", "DELIVERED_TO_BANK", "INTERNAL_PROCESSING",
            ]
            bank_ids = db.query(IssuedLGRecord.bank_id).filter(
                IssuedLGRecord.customer_id == customer.id,
                IssuedLGRecord.status.in_(live_statuses),
                IssuedLGRecord.bank_id.isnot(None),
            ).distinct().all()

            bank_ids = [b[0] for b in bank_ids]
            if not bank_ids:
                continue

            overdue_banks = []

            for bank_id in bank_ids:
                # 3. Find most recent COMPLETED reconciliation session for this bank
                last_session = db.query(ReconciliationSession).filter(
                    ReconciliationSession.customer_id == customer.id,
                    ReconciliationSession.bank_id == bank_id,
                    ReconciliationSession.status == "COMPLETED",
                ).order_by(ReconciliationSession.reviewed_at.desc()).first()

                if last_session and last_session.reviewed_at:
                    last_date = last_session.reviewed_at
                    if last_date.tzinfo is None:
                        last_date = last_date.replace(tzinfo=EEST)
                    else:
                        last_date = last_date.astimezone(EEST)
                    days_since = (current_time - last_date).days
                else:
                    days_since = 999  # Never reconciled

                if days_since >= d_threshold:
                    bank = db.query(models.Bank).filter(models.Bank.id == bank_id).first()
                    bank_name = bank.name if bank else f"Bank #{bank_id}"
                    overdue_banks.append({
                        "bank_id": bank_id,
                        "bank_name": bank_name,
                        "days_since": days_since,
                        "last_date": str(last_session.reviewed_at.date()) if (last_session and last_session.reviewed_at) else "Never",
                    })

            if not overdue_banks:
                continue

            # 4. Notify Corp Admins and End Users
            target_users = db.query(models.User).filter(
                models.User.customer_id == customer.id,
                models.User.role.in_(["corporate_admin", "end_user"]),
                models.User.is_deleted == False,
            ).all()

            if not target_users:
                continue

            bank_list = ", ".join(
                f"{b['bank_name']} ({b['days_since']}d)" for b in overdue_banks
            )
            message = (
                f"⚠️ Reconciliation Overdue: {len(overdue_banks)} bank(s) have not been "
                f"reconciled for over {d_threshold} days — {bank_list}"
            )

            target_ids = [u.id for u in target_users]
            to_emails = [u.email for u in target_users if u.email]

            try:
                notif = SystemNotificationCreate(
                    content=message,
                    notification_type="RECONCILIATION_OVERDUE",
                    start_date=datetime.now(),
                    end_date=datetime.now() + timedelta(days=7),
                    target_user_ids=target_ids,
                    target_customer_ids=[customer.id],
                    display_frequency="once",
                )
                crud_system_notification.create(db, obj_in=notif, user_id=1)
                db.flush()
                logger.info(
                    f"Reconciliation overdue notification sent for customer {customer.id}: "
                    f"{len(overdue_banks)} bank(s)"
                )
            except Exception as notif_err:
                logger.error(f"Failed to create reconciliation reminder notification: {notif_err}")

            if to_emails:
                try:
                    from app.services.issuance_notifications import get_common_communication_emails
                    email_settings, _ = get_customer_email_settings(db, customer.id)
                    cc_emails = get_common_communication_emails(db, customer.id)
                    recon_body_html = build_alert_email_html(
                        customer_name=customer.name,
                        title="Action Required: LG Position Reconciliation Overdue",
                        alert_type="warning",
                        message=f"{message} Please log in to the Treasury Management Platform and upload the latest bank position reports to complete the reconciliation process.",
                        cta_text="Perform Position Reconciliation",
                        cta_url=f"{get_frontend_base_url()}/issuance/reconciliation"
                    )
                    await send_email(
                        db=db,
                        to_emails=to_emails,
                        cc_emails=cc_emails,
                        subject_template="Action Required: LG Position Reconciliation Overdue",
                        body_template=recon_body_html,
                        template_data={},
                        email_settings=email_settings,
                        sender_name=customer.name,
                    )

                except Exception as email_err:
                    logger.error(f"Failed to send reconciliation reminder email: {email_err}")

        except Exception as e:
            db.rollback()
            logger.error(
                f"Error in reconciliation reminders for customer {customer.id}: {e}",
                exc_info=True
            )

    logger.info("Reconciliation reminders task completed.")


async def run_daily_issuance_maintenance_reminders(db: Session):
    """
    Daily background task for issuance maintenance print/delivery reminders.
    Mirrors the custody module's run_daily_print_reminders pattern.

    - Day 1+: Reminder email to the end user who created the action
    - Day 3+: Escalation email to corporate admins + CC common list
    """
    from app.models.models_issuance import IssuanceMaintenanceAction, IssuedLGRecord

    logger.info("Starting task: Issuance Maintenance Reminders.")

    customers = db.query(models.Customer).filter(models.Customer.is_deleted == False).all()
    if not customers:
        return

    current_time = datetime.now(EEST_TIMEZONE)

    for customer in customers:
        try:
            # Configurable thresholds (defaults: remind after 1 day, escalate after 3)
            d_remind = 1
            d_escalate = 3
            try:
                cfg_r = crud_customer_configuration.get_customer_config_or_global_fallback(
                    db, customer.id, "ISSUANCE_MAINTENANCE_REMINDER_DAYS"
                )
                if cfg_r and cfg_r.get("effective_value"):
                    d_remind = int(cfg_r["effective_value"])
            except Exception:
                db.rollback()
                pass
            try:
                cfg_e = crud_customer_configuration.get_customer_config_or_global_fallback(
                    db, customer.id, "ISSUANCE_MAINTENANCE_ESCALATION_DAYS"
                )
                if cfg_e and cfg_e.get("effective_value"):
                    d_escalate = int(cfg_e["effective_value"])
            except Exception:
                db.rollback()
                pass

            if d_remind >= d_escalate:
                continue

            # Find actions that need reminders:
            # - instruction_status = 'Instruction Issued' (letter sent but not delivered/confirmed)
            # - Not printed
            # - Not already cancelled
            actions = db.query(IssuanceMaintenanceAction).join(
                IssuedLGRecord, IssuanceMaintenanceAction.issued_lg_id == IssuedLGRecord.id
            ).filter(
                IssuedLGRecord.customer_id == customer.id,
                IssuanceMaintenanceAction.status == "EXECUTED",
                IssuanceMaintenanceAction.instruction_status == "Instruction Issued",
                IssuanceMaintenanceAction.is_printed == False,
                IssuanceMaintenanceAction.is_deleted == False,
            ).all()

            if not actions:
                continue

            email_settings, _ = get_customer_email_settings(db, customer.id)
            cc_emails = _get_common_cc_emails(db, customer.id)

            for action in actions:
                try:
                    # Calculate age
                    created_at = action.created_at
                    if isinstance(created_at, date) and not isinstance(created_at, datetime):
                        created_at = datetime.combine(created_at, datetime.min.time())
                    if created_at.tzinfo is None:
                        created_at = created_at.replace(tzinfo=EEST_TIMEZONE)
                    else:
                        created_at = created_at.astimezone(EEST_TIMEZONE)

                    days_old = (current_time - created_at).days

                    # Check notification state
                    data = dict(action.action_data or {})
                    notif_status = data.get("print_notification_status", "NONE")

                    action_mode = None
                    if days_old >= d_escalate and notif_status in ("REMINDER_SENT", "NONE"):
                        action_mode = "ESCALATE"
                    elif days_old >= d_remind and notif_status == "NONE":
                        action_mode = "REMIND"

                    if not action_mode:
                        continue

                    # Get LG ref for email
                    lg = db.query(IssuedLGRecord).filter(IssuedLGRecord.id == action.issued_lg_id).first()
                    ref = lg.lg_ref_number if lg else str(action.issued_lg_id)

                    is_escalation = (action_mode == "ESCALATE")

                    # Recipients
                    to_emails = []
                    if is_escalation:
                        # Escalation goes to corporate admins
                        admins = db.query(models.User).filter(
                            models.User.customer_id == customer.id,
                            models.User.role == UserRole.CORPORATE_ADMIN,
                            models.User.is_deleted == False
                        ).all()
                        to_emails = [a.email for a in admins if a.email]
                    elif action.initiated_by_user_id:
                        # Reminder goes to the action creator
                        user = db.query(models.User).filter(models.User.id == action.initiated_by_user_id).first()
                        if user and user.email:
                            to_emails = [user.email]

                    if not to_emails:
                        continue

                    # Build email
                    color = "#dc2626" if is_escalation else "#b45309"
                    icon = "🚨" if is_escalation else "⏰"
                    label = "ESCALATION" if is_escalation else "Reminder"

                    subject = f"{icon} {label}: LG {ref} — {action.action_type.replace('_', ' ')} letter not yet printed ({days_old} days)"
                    
                    table_details = f"""
                    <table style="width: 100%; border-collapse: collapse; text-align: left;">
                        <tr style="border-bottom: 1px solid #e2e8f0;"><td style="padding: 8px 12px; font-weight: 600; color: #475569;">LG Reference:</td><td style="padding: 8px 12px; font-weight: 700;">{ref}</td></tr>
                        <tr style="border-bottom: 1px solid #e2e8f0;"><td style="padding: 8px 12px; font-weight: 600; color: #475569;">Action Type:</td><td style="padding: 8px 12px;">{action.action_type.replace('_', ' ')}</td></tr>
                        <tr><td style="padding: 8px 12px; font-weight: 600; color: #475569;">Days Since Issue:</td><td style="padding: 8px 12px; font-weight: 700; color: {color};">{days_old} days</td></tr>
                    </table>
                    """

                    escalation_msg = "This is an escalation notice. Please ensure the letter is printed and delivered to the bank promptly." if is_escalation else "Please print and deliver the instruction letter to the bank at your earliest convenience."

                    body = build_alert_email_html(
                        customer_name=customer.name,
                        title=f"{icon} Maintenance Letter — Print {label}",
                        alert_type="critical" if is_escalation else "warning",
                        message=f"The <strong>{action.action_type.replace('_', ' ')}</strong> letter for LG <strong>{ref}</strong> was issued <strong>{days_old} days ago</strong> but has not been printed yet. {escalation_msg}",
                        details_table_html=table_details,
                        cta_text="View in Action Center",
                        cta_url=f"{get_frontend_base_url()}/corporate-admin/issuance/issued-lgs"
                    )

                    sent = await send_email(
                        db=db, to_emails=to_emails, cc_emails=cc_emails,
                        subject_template=subject, body_template=body, template_data={},

                        email_settings=email_settings, sender_name=customer.name
                    )

                    if sent:
                        data["print_notification_status"] = "ESCALATION_SENT" if is_escalation else "REMINDER_SENT"
                        action.action_data = data
                        db.add(action)

                        log_action(
                            db, None,
                            "ISSUANCE_MAINTENANCE_PRINT_ESCALATION_SENT" if is_escalation else "ISSUANCE_MAINTENANCE_PRINT_REMINDER_SENT",
                            "IssuanceMaintenanceAction", action.id,
                            {"recipient": to_emails, "days_overdue": days_old},
                            customer.id, action.issued_lg_id
                        )
                        db.flush()

                except Exception as action_err:
                    db.rollback()
                    logger.error(f"Error processing reminder for action {action.id}: {action_err}", exc_info=True)

        except Exception as e:
            db.rollback()
            logger.error(f"Error in issuance maintenance reminders for customer {customer.id}: {e}", exc_info=True)
        finally:
            db.commit()

    logger.info("Issuance Maintenance Reminders task completed.")


# ==============================================================================
# AUTO-REJECT EXPIRED ISSUANCE, MAINTENANCE & ADMIN APPROVAL REQUESTS
# ==============================================================================

def _resolve_max_pending_days(db: Session, customer_id: Optional[int], cache: Dict[Optional[int], Optional[int]]) -> Optional[int]:
    if customer_id in cache:
        return cache[customer_id]
    from app.crud.crud import crud_global_configuration
    max_days: Optional[int] = None
    if customer_id:
        try:
            cfg = crud_customer_configuration.get_customer_config_or_global_fallback(
                db, customer_id, GlobalConfigKey.APPROVAL_REQUEST_MAX_PENDING_DAYS
            )
            if cfg and cfg.get("effective_value") is not None:
                max_days = int(cfg["effective_value"])
        except (ValueError, TypeError):
            max_days = None
    if max_days is None:
        global_cfg = crud_global_configuration.get_by_key(db, GlobalConfigKey.APPROVAL_REQUEST_MAX_PENDING_DAYS)
        if global_cfg and global_cfg.value_default is not None:
            try:
                max_days = int(global_cfg.value_default)
            except (ValueError, TypeError):
                max_days = None
    cache[customer_id] = max_days
    return max_days


def _coerce_utc(val: Any) -> Optional[datetime]:
    from datetime import timezone
    if val is None:
        return None
    if isinstance(val, str):
        try:
            val = datetime.fromisoformat(val.replace("Z", "+00:00"))
        except Exception:
            return None
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc) if val.tzinfo else val.replace(tzinfo=timezone.utc)
    return None


async def run_daily_issuance_approval_timeout(db: Session):
    """
    Auto-rejects ALL expired pending approvals across Issuance, Maintenance & Admin Changes
    beyond each customer's configured APPROVAL_REQUEST_MAX_PENDING_DAYS:
      1. IssuedLGRecord in CANCEL_REQUESTED (restores previous status)
      2. IssuanceRequest in EDIT_REQUESTED (restores previous status)
      3. IssuanceRequest in CANCELLATION_REQUESTED (restores pre_cancel_status)
      4. IssuanceRequest in PENDING_APPROVAL (transitions to REJECTED)
      5. IssuanceMaintenanceAction in PENDING_APPROVAL (transitions to AUTO_REJECTED_EXPIRED)
      6. AdminChangeRequest in PENDING (transitions to REJECTED)
    """
    from datetime import timezone
    from sqlalchemy.orm.attributes import flag_modified
    from app.models.models_issuance import (
        IssuedLGRecord,
        IssuanceRequest,
        IssuanceMaintenanceAction,
        AdminChangeRequest,
    )

    logger.info("Running daily issuance, maintenance & admin approval timeout check...")

    now_utc = datetime.now(timezone.utc)
    max_days_cache: Dict[Optional[int], Optional[int]] = {}
    auto_rejected_count = 0

    # 1. Auto-reject CANCEL_REQUESTED IssuedLGRecords (metadata lives on linked IssuanceRequest + custody_transfer_log)
    pending_cancels = db.query(IssuedLGRecord).filter(
        IssuedLGRecord.status == "CANCEL_REQUESTED",
    ).all()

    for lg in pending_cancels:
        try:
            max_days = _resolve_max_pending_days(db, lg.customer_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            linked_request = db.query(IssuanceRequest).filter(IssuanceRequest.lg_record_id == lg.id).first()
            if not linked_request and lg.request_id:
                linked_request = db.query(IssuanceRequest).filter(IssuanceRequest.id == lg.request_id).first()
            req_meta = dict(linked_request.metadata_json or {}) if linked_request and linked_request.metadata_json else {}
            cancel_meta = req_meta.get("pending_cancellation")

            if not cancel_meta:
                for entry in reversed(lg.custody_transfer_log or []):
                    if isinstance(entry, dict) and entry.get("action") == "CANCEL_REQUESTED":
                        cancel_meta = {
                            "cancel_reason": entry.get("reason", ""),
                            "previous_status": entry.get("previous_status", "INTERNAL_PROCESSING"),
                            "requested_by_user_id": entry.get("user_id"),
                            "requested_at": entry.get("timestamp"),
                        }
                        break
            cancel_meta = cancel_meta or {}

            requested_at = _coerce_utc(cancel_meta.get("requested_at")) or _coerce_utc(lg.updated_at) or _coerce_utc(lg.created_at)
            if not requested_at or requested_at >= cutoff:
                continue

            previous_status = cancel_meta.get("previous_status", "INTERNAL_PROCESSING")
            lg.status = previous_status

            if linked_request and "pending_cancellation" in req_meta:
                req_meta.pop("pending_cancellation", None)
                linked_request.metadata_json = req_meta
                flag_modified(linked_request, "metadata_json")
                db.add(linked_request)

            ctl = list(lg.custody_transfer_log or [])
            ctl.append({
                "action": "CANCEL_AUTO_REJECTED",
                "reason": f"Auto-rejected: exceeded {max_days}-day approval window.",
                "restored_status": previous_status,
                "timestamp": now_utc.isoformat(),
            })
            lg.custody_transfer_log = ctl
            flag_modified(lg, "custody_transfer_log")
            db.add(lg)

            log_action(
                db, None, "LG_CANCEL_AUTO_REJECTED",
                "IssuedLGRecord", lg.id,
                {"max_days": max_days, "restored_status": previous_status},
                lg.customer_id,
            )

            try:
                requestor_id = cancel_meta.get("requested_by_user_id")
                if requestor_id:
                    _now = datetime.utcnow()
                    notif = SystemNotificationCreate(
                        content=f"Your cancellation request for LG {lg.lg_ref_number} was automatically "
                                f"rejected — no admin response within {max_days} days.",
                        notification_type="LG_CANCEL_AUTO_REJECTED",
                        start_date=_now,
                        end_date=_now + timedelta(days=30),
                        target_user_ids=[requestor_id],
                        target_customer_ids=[lg.customer_id],
                    )
                    crud_system_notification.create(db, obj_in=notif, user_id=1)
            except Exception:
                pass

            auto_rejected_count += 1
            logger.info(f"Auto-rejected cancel request for LG {lg.id} ({lg.lg_ref_number})")

        except Exception as e:
            logger.error(f"Error auto-rejecting cancel for LG {lg.id}: {e}", exc_info=True)

    # 2. Auto-reject EDIT_REQUESTED IssuanceRequests
    pending_edits = db.query(IssuanceRequest).filter(
        IssuanceRequest.status == "EDIT_REQUESTED",
    ).all()

    for req in pending_edits:
        try:
            max_days = _resolve_max_pending_days(db, req.customer_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            meta = dict(req.metadata_json or {})
            edit_meta = meta.get("pending_edit", {})
            requested_at = _coerce_utc(edit_meta.get("requested_at")) or _coerce_utc(req.updated_at) or _coerce_utc(req.created_at)
            if not requested_at or requested_at >= cutoff:
                continue

            previous_status = edit_meta.get("previous_status", "APPROVED_INTERNAL")
            req.status = previous_status

            if "pending_edit" in meta:
                del meta["pending_edit"]
            req.metadata_json = meta
            flag_modified(req, "metadata_json")

            audit = list(req.approval_chain_audit or [])
            audit.append({
                "action": "EDIT_AUTO_REJECTED",
                "reason": f"Auto-rejected: exceeded {max_days}-day approval window.",
                "restored_status": previous_status,
                "timestamp": now_utc.isoformat(),
            })
            req.approval_chain_audit = audit
            flag_modified(req, "approval_chain_audit")
            db.add(req)

            log_action(
                db, None, "ISSUANCE_EDIT_AUTO_REJECTED",
                "IssuanceRequest", req.id,
                {"max_days": max_days, "restored_status": previous_status},
                req.customer_id,
            )

            auto_rejected_count += 1
            logger.info(f"Auto-rejected edit request for request {req.id} ({req.serial_number})")

        except Exception as e:
            logger.error(f"Error auto-rejecting edit for request {req.id}: {e}", exc_info=True)

    # 3. Auto-reject CANCELLATION_REQUESTED IssuanceRequests
    pending_req_cancels = db.query(IssuanceRequest).filter(
        IssuanceRequest.status == "CANCELLATION_REQUESTED",
    ).all()

    for req in pending_req_cancels:
        try:
            max_days = _resolve_max_pending_days(db, req.customer_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            meta = dict(req.metadata_json or {})
            audit = list(req.approval_chain_audit or [])
            cancel_ts = None
            for entry in reversed(audit):
                if isinstance(entry, dict) and entry.get("action") == "CANCELLATION_REQUESTED":
                    cancel_ts = _coerce_utc(entry.get("timestamp"))
                    break
            requested_at = cancel_ts or _coerce_utc(req.updated_at) or _coerce_utc(req.created_at)
            if not requested_at or requested_at >= cutoff:
                continue

            previous_status = meta.get("pre_cancel_status", "APPROVED_INTERNAL")
            req.status = previous_status
            req.cancellation_reason = None
            meta.pop("pre_cancel_status", None)
            req.metadata_json = meta
            flag_modified(req, "metadata_json")

            audit.append({
                "action": "CANCELLATION_AUTO_REJECTED",
                "reason": f"Auto-rejected: exceeded {max_days}-day approval window.",
                "restored_status": previous_status,
                "timestamp": now_utc.isoformat(),
            })
            req.approval_chain_audit = audit
            flag_modified(req, "approval_chain_audit")
            db.add(req)

            log_action(
                db, None, "ISSUANCE_CANCELLATION_AUTO_REJECTED",
                "IssuanceRequest", req.id,
                {"max_days": max_days, "restored_status": previous_status},
                req.customer_id,
            )

            auto_rejected_count += 1
            logger.info(f"Auto-rejected cancellation request for IssuanceRequest {req.id} ({req.serial_number})")

        except Exception as e:
            logger.error(f"Error auto-rejecting cancellation for request {req.id}: {e}", exc_info=True)

    # 4. Auto-reject PENDING_APPROVAL IssuanceRequests
    pending_issuance_reqs = db.query(IssuanceRequest).filter(
        IssuanceRequest.status == "PENDING_APPROVAL",
        IssuanceRequest.is_deleted == False,
    ).all()

    for req in pending_issuance_reqs:
        try:
            max_days = _resolve_max_pending_days(db, req.customer_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            ref_ts = _coerce_utc(req.updated_at) or _coerce_utc(req.created_at)
            if not ref_ts or ref_ts >= cutoff:
                continue

            expired_approvers = [int(x) for x in (req.pending_approver_users or [])]
            reason_msg = f"Request automatically rejected as it exceeded the maximum pending duration of {max_days} days."
            req.status = "REJECTED"
            req.pending_approver_users = []
            req.signatures_collected = 0
            req.revision_notes = reason_msg

            audit = list(req.approval_chain_audit or [])
            audit.append({
                "action": "AUTO_REJECTED_EXPIRED",
                "step": req.current_approval_step,
                "notes": reason_msg,
                "reason": reason_msg,
                "expired_approver_user_ids": expired_approvers,
                "timestamp": now_utc.isoformat(),
            })
            req.approval_chain_audit = audit
            flag_modified(req, "approval_chain_audit")
            db.add(req)

            log_action(
                db, None, "ISSUANCE_REQUEST_AUTO_REJECTED",
                "IssuanceRequest", req.id,
                {"serial_number": req.serial_number, "max_days": max_days, "reason": reason_msg},
                req.customer_id,
            )

            auto_rejected_count += 1
            logger.info(f"Auto-rejected expired IssuanceRequest {req.id} ({req.serial_number})")

        except Exception as e:
            logger.error(f"Error auto-rejecting IssuanceRequest {req.id}: {e}", exc_info=True)

    # 5. Auto-reject PENDING_APPROVAL IssuanceMaintenanceActions
    pending_maint_actions = db.query(IssuanceMaintenanceAction).filter(
        IssuanceMaintenanceAction.status == "PENDING_APPROVAL",
    ).all()

    for action in pending_maint_actions:
        try:
            lg = db.query(IssuedLGRecord).filter(IssuedLGRecord.id == action.issued_lg_id).first()
            cust_id = lg.customer_id if lg else None
            max_days = _resolve_max_pending_days(db, cust_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            ref_ts = _coerce_utc(action.updated_at) or _coerce_utc(action.created_at)
            if not ref_ts or ref_ts >= cutoff:
                continue

            expired_approvers = [int(x) for x in (action.pending_approver_users or [])]
            reason_msg = f"Maintenance action automatically rejected as it exceeded the maximum pending duration of {max_days} days."
            action.status = "AUTO_REJECTED_EXPIRED"
            action.pending_approver_users = []

            history = list(action.approval_history or [])
            history.append({
                "action": "AUTO_REJECTED_EXPIRED",
                "step": action.current_step_number,
                "reason": reason_msg,
                "notes": reason_msg,
                "expired_approver_user_ids": expired_approvers,
                "timestamp": now_utc.isoformat(),
            })
            action.approval_history = history
            flag_modified(action, "approval_history")
            db.add(action)

            if cust_id:
                log_action(
                    db, None, f"ISSUANCE_MAINTENANCE_{action.action_type}_AUTO_REJECTED",
                    "IssuanceMaintenanceAction", action.id,
                    {"lg_ref": lg.lg_ref_number if lg else None, "max_days": max_days, "reason": reason_msg},
                    cust_id,
                )

            auto_rejected_count += 1
            logger.info(f"Auto-rejected expired IssuanceMaintenanceAction {action.id} ({action.action_type})")

        except Exception as e:
            logger.error(f"Error auto-rejecting IssuanceMaintenanceAction {action.id}: {e}", exc_info=True)

    # 6. Auto-reject PENDING AdminChangeRequests
    pending_admin_changes = db.query(AdminChangeRequest).filter(
        AdminChangeRequest.status == "PENDING",
    ).all()

    for change in pending_admin_changes:
        try:
            max_days = _resolve_max_pending_days(db, change.customer_id, max_days_cache)
            if not max_days:
                continue
            cutoff = now_utc - timedelta(days=max_days)

            ref_ts = _coerce_utc(change.created_at)
            if not ref_ts or ref_ts >= cutoff:
                continue

            reason_msg = f"Admin configuration change automatically rejected as it exceeded the maximum pending duration of {max_days} days."
            change.status = "REJECTED"
            change.rejection_reason = reason_msg
            db.add(change)

            log_action(
                db, None, "ADMIN_CHANGE_REQUEST_AUTO_REJECTED",
                "AdminChangeRequest", change.id,
                {"change_type": change.change_type, "max_days": max_days, "reason": reason_msg},
                change.customer_id,
            )

            auto_rejected_count += 1
            logger.info(f"Auto-rejected expired AdminChangeRequest {change.id} ({change.change_type})")

        except Exception as e:
            logger.error(f"Error auto-rejecting AdminChangeRequest {change.id}: {e}", exc_info=True)

    if auto_rejected_count > 0:
        db.commit()
        logger.info(f"Auto-rejected {auto_rejected_count} expired issuance/maintenance/admin approval(s).")
    else:
        logger.info("No expired issuance/maintenance/admin approvals found.")

async def run_daily_auto_reject_expired_requests(db: Session):
    """
    Auto-rejects core system approval requests (Maker-Checker) that have exceeded
    the APPROVAL_REQUEST_MAX_PENDING_DAYS configuration.
    """
    logger.info("Running daily auto-rejection of expired core approval requests...")
    try:
        from app.crud.crud_approval_request import crud_approval_request
        crud_approval_request.auto_reject_expired_requests(db)
    except Exception as e:
        logger.error(f"Error during auto-rejection of expired requests: {e}", exc_info=True)


async def run_inbox_email_poll(db: Session):
    """
    Periodic background job: polls IMAP mailboxes for all customers with active Smart Inbox settings.
    Runs in a background thread via asyncio.to_thread so it never freezes the FastAPI async event loop.
    """
    logger.info("Running Smart Inbox periodic email polling...")
    try:
        import asyncio
        from app.services.inbox_polling_service import inbox_polling_service
        await asyncio.to_thread(inbox_polling_service.poll_all_active_customers, db)
    except Exception as e:
        logger.error(f"Error in Smart Inbox email polling job: {e}", exc_info=True)


async def run_inbox_scheduled_outbound(db: Session):
    """
    Daily background job: sends scheduled position/statement requests to banks.
    Runs in a background thread via asyncio.to_thread so it never freezes the FastAPI async event loop.
    """
    logger.info("Running Smart Inbox scheduled outbound requests...")
    try:
        import asyncio
        from app.services.inbox_outbound_service import inbox_outbound_service
        await asyncio.to_thread(inbox_outbound_service.send_scheduled_requests, db)
    except Exception as e:
        logger.error(f"Error in Smart Inbox scheduled outbound job: {e}", exc_info=True)


async def run_daily_memory_maintenance(db: Session):
    """
    Daily off-peak system memory defragmentation (scheduled at 3:15 AM Cairo time).
    1. Triggers Python generational garbage collection.
    2. On Linux containers (Render), invokes glibc malloc_trim(0) to release freed heap pages back to the OS.
    """
    logger.info("Running daily off-peak system memory maintenance & defragmentation...")
    try:
        import gc
        collected = gc.collect()
        logger.info(f"Garbage collector freed {collected} cyclical objects.")
        
        # Release unmapped C/glibc heap pages back to the operating system
        try:
            import ctypes
            libc = ctypes.CDLL("libc.so.6")
            res = libc.malloc_trim(0)
            logger.info(f"Linux glibc malloc_trim(0) executed with result: {res}")
        except Exception as trim_err:
            logger.debug(f"malloc_trim skipped (non-Linux or glibc unavailable): {trim_err}")
            
    except Exception as e:
        logger.warning(f"Error during memory maintenance job: {e}")


async def run_quiet_times_dealer_mobile_reminders(db: Session):
    """
    Daily off-peak / quiet-hours job (scheduled at 16:30 Cairo time, after main trading hours):
    Quietly sends an optional Grow-branded invitation to bank dealers with NO linked device.
    Strictly enforces:
    - Calm, non-pushy language with clear assurance that web portal remains fully functional.
    - 45-day cooldown between emails.
    - Only dealers whose bank allows dealer mobile alerts.
    - Only dealers with zero active linked push devices.
    """
    logger.info("Running quiet-times dealer mobile alert reminder check...")
    try:
        from app.services.dealer_alert_reminder_service import process_quiet_times_dealer_reminders
        sent_count = await process_quiet_times_dealer_reminders(db)
        logger.info(f"Quiet-times dealer reminders completed: {sent_count} emails dispatched.")
    except Exception as e:
        logger.error(f"Error in quiet-times dealer reminder job: {e}", exc_info=True)


async def run_market_news_rss_sync(db: Session):
    """Syncs free CBE + official central-bank/macro RSS feeds into MarketNewsItem."""
    logger.info("Running free market & central bank RSS news sync...")
    try:
        from app.services.weekly_bulletin_service import sync_free_market_news
        res = await sync_free_market_news(db)
        logger.info(f"Free market news sync complete: {res.get('inserted', 0)} new items.")
    except Exception as e:
        logger.error(f"Error in market news RSS sync: {e}", exc_info=True)


async def run_weekly_corporate_bulletin(db: Session):
    """Sends the Weekly Automated Executive Bulletin to all opted-in Corporate Admins."""
    logger.info("Running Weekly Corporate Executive Bulletin dispatch...")
    try:
        from app.models.models_bulletin import WeeklyBulletinSubscription
        from app.services.weekly_bulletin_service import (
            sync_free_market_news,
            build_and_send_bulletin_for_subscription,
        )

        # Refresh news once globally before iterating subscribers
        await sync_free_market_news(db)

        subs = (
            db.query(WeeklyBulletinSubscription)
            .filter(
                WeeklyBulletinSubscription.is_subscribed == True,
                WeeklyBulletinSubscription.is_deleted == False,
            )
            .all()
        )
        sent_count = 0
        for sub in subs:
            try:
                res = await build_and_send_bulletin_for_subscription(db, sub, send_now=True)
                if res.get("sent"):
                    sent_count += 1
            except Exception as sub_err:
                logger.warning(f"Weekly bulletin failed for subscription {sub.id}: {sub_err}")
                db.rollback()
        logger.info(f"Weekly Corporate Bulletin dispatch complete: {sent_count}/{len(subs)} sent.")
    except Exception as e:
        logger.error(f"Error in weekly corporate bulletin job: {e}", exc_info=True)




