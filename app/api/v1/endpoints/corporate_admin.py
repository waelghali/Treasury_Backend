# app/api/v1/endpoints/corporate_admin.py

import os
import sys
import importlib.util
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Any, Dict
import asyncio

import io
import csv
from fastapi.responses import StreamingResponse

from fastapi import APIRouter, Depends, HTTPException, status, Request, Query, Body, BackgroundTasks

from sqlalchemy.orm import Session, selectinload, joinedload
from sqlalchemy import func

from app.database import get_db
from app.schemas.all_schemas import (
    CustomerEntityCreate, CustomerEntityUpdate, CustomerOut, CustomerEntityOut,
    UserCreateCorporateAdmin, UserUpdateCorporateAdmin, UserOut, 
    # MODIFIED: Use new unified LGCategory schemas
    LGCategoryCreate, LGCategoryUpdate, LGCategoryOut,
    DepartmentCreate, DepartmentUpdate, DepartmentOut,
    ApprovalGroupCreate, ApprovalGroupUpdate, ApprovalGroupOut,
    CustomerConfigurationCreate, CustomerConfigurationUpdate, CustomerConfigurationOut,
    CustomerEmailSettingCreate, CustomerEmailSettingUpdate, CustomerEmailSettingOut,
    Token,
    ApprovalRequestOut,
    ApprovalRequestUpdate,
    InternalOwnerContactOut, AuditLogOut, LGRecordOut, LGInstructionOut,
    SystemNotificationOut, BankOut, CurrencyOut,
)

from app.crud.crud import (
    crud_customer, crud_customer_entity, crud_user,
    # MODIFIED: Removed crud_universal_category
    crud_lg_category,
    crud_global_configuration, crud_customer_configuration,
    crud_audit_log, log_action,
    crud_permission, crud_role_permission,
    crud_approval_request,
    crud_customer_email_setting,
    crud_lg_record,
    crud_internal_owner_contact, crud_lg_instruction,
    crud_system_notification,
    crud_system_notification_view_log,
    crud_bank, crud_currency,
)
from app.crud.crud_org import crud_department, crud_approval_group
import app.models as models
from app.models import (
    InternalOwnerContact, LGCategory, Bank, Currency, IssuingMethod, Rule,User,
    ApprovalRequest,CustomerEntity,
    UserCustomerEntityAssociation,
    LGCategoryCustomerEntityAssociation,
    Customer,
    CustomerEmailSetting,
)
from app.constants import UserRole, GlobalConfigKey, ConfigScope, ApprovalRequestStatusEnum, SubscriptionStatus
from app.crud.crud_config import resolve_config_scope
from app.core.ai_integration import generate_signed_gcs_url, _check_bucket_access
# FIX: Ensure get_global_email_settings is imported alongside the others.
# Although you are currently only using get_global_email_settings, keeping 
# get_customer_email_settings imported is generally safer for a complex file.
from app.core.email_service import (
    get_customer_email_settings as get_customer_email_settings_service, 
    get_global_email_settings, # <-- CRITICAL ADDITION
    send_email, 
    EmailSettings
)

# --- Explicitly load core.security using importlib ---
try:
    current_file_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.abspath(os.path.join(current_file_dir, '..', '..', '..'))
    
    security_module_path = os.path.join(project_root, 'core', 'security.py')

    if not os.path.exists(security_module_path):
        raise FileNotFoundError(f"Expected core/security.py at {security_module_path} but it was not found.")
    
    spec = importlib.util.spec_from_file_location("core.security", security_module_path)
    core_security = importlib.util.module_from_spec(spec)
    sys.modules["core.security"] = core_security
    spec.loader.exec_module(core_security)
    from core.security import (
        TokenData,
        HasPermission,
        get_current_active_user,
        get_current_corporate_admin_context,
        get_current_approver_context,
        get_current_user,
        get_client_ip,
        require_issuance_module,
    )
except Exception as e:
    print(f"FATAL ERROR (corporate_admin.py): Could not import core.security module directly. Error: {e}")
    raise

import logging
logger = logging.getLogger(__name__)
router = APIRouter()

# NEW DEPENDENCY: Check subscription status
def check_subscription_status(
    current_user: TokenData = Depends(get_current_corporate_admin_context)
):
    if current_user.subscription_status == SubscriptionStatus.EXPIRED:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is expired. Access is denied. Please contact the system owner to renew."
        )
    # Allows 'active' and 'grace' statuses to pass
    return current_user

# WRAPPER DEPENDENCY for write operations during grace period
def check_for_read_only_mode(
    current_user: TokenData = Depends(check_subscription_status)
):
    if current_user.subscription_status == SubscriptionStatus.GRACE:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is in grace period. Write operations are disabled. Access is read-only."
        )
    return current_user

# Approver-compatible subscription checks (allows both CORPORATE_ADMIN and CHECKER roles)
def check_approver_subscription_status(
    current_user: TokenData = Depends(get_current_approver_context)
):
    if current_user.subscription_status == SubscriptionStatus.EXPIRED:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is expired. Access is denied. Please contact the system owner to renew."
        )
    return current_user

def check_approver_for_read_only_mode(
    current_user: TokenData = Depends(check_approver_subscription_status)
):
    if current_user.subscription_status == SubscriptionStatus.GRACE:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is in grace period. Write operations are disabled. Access is read-only."
        )
    return current_user

# --- Corporate Admin API Status ---
@router.get("/status", dependencies=[Depends(check_subscription_status)])
def get_corporate_admin_status(
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Checks the status of the Corporate Admin API and returns basic user info.
    """
    return {"message": f"Corporate Admin API is up and running for {corporate_admin_context.email} (Customer ID: {corporate_admin_context.customer_id})!"}


# --- Dashboard Metrics ---
@router.get("/dashboard-metrics", response_model=Dict[str, Any], dependencies=[Depends(check_subscription_status)])
def get_dashboard_metrics(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Retrieves key metrics for the Corporate Admin dashboard, providing an overview of their organization's status.
    """
    customer_id = corporate_admin_context.customer_id

    # Total Active Users for this customer
    total_active_users = db.query(User).filter(
        User.customer_id == customer_id,
        User.is_deleted == False
    ).count()

    # Total LG Categories (customer-specific + universal)
    total_customer_categories = db.query(LGCategory).filter(
        LGCategory.customer_id == customer_id,
        LGCategory.is_deleted == False
    ).count()
    total_universal_categories = db.query(LGCategory).filter(
        LGCategory.customer_id.is_(None),
        LGCategory.is_deleted == False
    ).count()
    total_lg_categories = total_customer_categories + total_universal_categories

    # Pending Approvals Count
    pending_approvals_count = db.query(ApprovalRequest).filter(
        ApprovalRequest.customer_id == customer_id,
        ApprovalRequest.status == ApprovalRequestStatusEnum.PENDING
    ).count()

    customer_obj = crud_customer.get(db, customer_id)
    customer_name = customer_obj.name if customer_obj else "Unknown Customer"

    return {
        "total_active_users": total_active_users,
        "total_lg_categories": total_lg_categories,
        "pending_approvals_count": pending_approvals_count,
        "customer_name": customer_name
    }

@router.get("/my-subscription", response_model=CustomerOut, dependencies=[Depends(check_subscription_status)])
def get_my_subscription_details(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Retrieves full subscription details for the current logged-in Corporate Admin.
    Includes dates, status, and usage limits vs consumption.
    """
    customer_id = corporate_admin_context.customer_id
    
    # We use get_with_relations to ensure we load the plan and other nested data
    customer = crud_customer.get_with_relations(db, customer_id)
    
    if not customer:
        raise HTTPException(status_code=404, detail="Customer record not found.")
        
    return customer

# --- Password Change Endpoint (Forced Login) ---
# This endpoint should NOT be protected by subscription status checks
@router.post("/users/change-password-on-first-login", response_model=Token)
async def change_password_on_first_login(
    new_password: str = Body(..., embed=True, min_length=8),
    db: Session = Depends(get_db),
    current_user_token_data: TokenData = Depends(get_current_user),
    request: Request = None
):
    """
    Allows a user whose must_change_password flag is True to set a new password.
    After successful change, issues a new JWT token with must_change_password set to False.
    This endpoint explicitly bypasses the get_current_active_user check.
    """
    client_host = get_client_ip if request else None

    db_user = db.query(User).filter(User.id == current_user_token_data.user_id, User.is_deleted == False).first()
    if not db_user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found.")

    if not db_user.must_change_password:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Password change not required for this user. You can change your password from your profile settings."
        )

    try:
        from app.auth_v2.services import auth_service
        from app.core.hashing import verify_password
        if verify_password(new_password, db_user.password_hash):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="New password must be different from your current password."
            )
        await auth_service._validate_password_policy(new_password, db, customer_id=db_user.customer_id)
        updated_user = crud_user.change_password_on_first_login(db, db_user, new_password, current_user_token_data.user_id)

        new_token_data = await auth_service.build_user_token_data(db, updated_user)
        new_token_data["must_change_password"] = False
        access_token_expires = timedelta(minutes=core_security.ACCESS_TOKEN_EXPIRE_MINUTES)
        new_access_token = core_security.create_access_token(
            data=new_token_data, expires_delta=access_token_expires
        )

        log_action(db, user_id=updated_user.id, action_type="PASSWORD_CHANGE_FIRST_LOGIN_SUCCESS", entity_type="User", entity_id=updated_user.id, details={"email": updated_user.email}, customer_id=updated_user.customer_id)
        
        return Token(access_token=new_access_token, token_type="bearer")

    except HTTPException as e:
        log_action(db, user_id=current_user_token_data.user_id, action_type="PASSWORD_CHANGE_FIRST_LOGIN_FAILED", entity_type="User", entity_id=current_user_token_data.user_id, details={"email": db_user.email, "reason": str(e.detail)}, customer_id=current_user_token_data.customer_id)
        raise
    except Exception as e:
        log_action(db, user_id=current_user_token_data.user_id, action_type="PASSWORD_CHANGE_FIRST_LOGIN_FAILED", entity_type="User", entity_id=current_user_token_data.user_id, details={"email": db_user.email, "customer_id": current_user_token_data.customer_id, "reason": str(e)}, customer_id=current_user_token_data.customer_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


# --- Customer Entity Management (within Corporate Admin's customer scope) ---
# All write operations must use check_for_read_only_mode
@router.post("/customer-entities/", response_model=CustomerEntityOut, status_code=status.HTTP_201_CREATED, dependencies=[Depends(check_for_read_only_mode)])
def create_customer_entity(
    entity_in: CustomerEntityCreate, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:create")),
    request: Request = None
):
    client_host = get_client_ip if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Legal entity setup")

    try:
        # FIX: Call get_with_relations with positional argument for customer_id
        customer_check = crud_customer.get_with_relations(db, customer_id)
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

        existing_entity_name = crud_customer_entity.get_by_name_for_customer(db, customer_id, entity_in.entity_name)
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
                
        db_entity = crud_customer_entity.create(db, obj_in=entity_in, customer_id=customer_id, user_id=corporate_admin_context.user_id)
        
        return db_entity
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="CustomerEntity", entity_id=None, details={"entity_name": entity_in.entity_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="CustomerEntity", entity_id=None, details={"entity_name": entity_in.entity_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


@router.get("/customer-entities/", response_model=List[CustomerEntityOut], dependencies=[Depends(check_subscription_status)])
def list_customer_entities(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:view"))
):
    customer_id = corporate_admin_context.customer_id
    entities = crud_customer_entity.get_all_for_customer(db, customer_id)
    return entities

@router.get("/customer-entities/{entity_id}", response_model=CustomerEntityOut, dependencies=[Depends(check_subscription_status)])
def read_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:view"))
):
    db_entity = crud_customer_entity.get(db, entity_id)
    if not db_entity or db_entity.customer_id != corporate_admin_context.customer_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer entity not found or does not belong to your customer.")
    return db_entity

@router.put("/customer-entities/{entity_id}", response_model=CustomerEntityOut, dependencies=[Depends(check_for_read_only_mode)])
def update_customer_entity(
    entity_id: int, 
    entity_in: CustomerEntityUpdate, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:edit")),
    request: Request = None
):
    client_host = get_client_ip if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Legal entity setup")

    try:
        db_entity = crud_customer_entity.get(db, entity_id)
        if not db_entity or db_entity.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer entity not found or does not belong to your customer.")
        
        if entity_in.entity_name is not None and entity_in.entity_name.lower() != db_entity.entity_name.lower():
            existing_entity = crud_customer_entity.get_by_name_for_customer(db, customer_id, entity_in.entity_name)
            if existing_entity and existing_entity.id != entity_id:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer."
                )
        
        if entity_in.code is not None and entity_in.code.lower() != db_entity.code.lower():
            existing_entity_code = crud_customer_entity.get_by_code_for_customer(db, customer_id, entity_in.code)
            if existing_entity_code and existing_entity_code.id != entity_id and existing_entity_code.is_deleted == False:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Entity with code '{entity_in.code}' already exists for this customer."
                )
                
        updated_entity = crud_customer_entity.update(db, db_obj=db_entity, obj_in=entity_in, user_id=corporate_admin_context.user_id)
        
        return updated_entity
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": entity_in.entity_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": entity_in.entity_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.delete("/customer-entities/{entity_id}", response_model=CustomerEntityOut, dependencies=[Depends(check_for_read_only_mode)])
def delete_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:delete")),
    request: Request = None
):
    client_host = get_client_ip if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Legal entity setup")

    try:
        db_entity = crud_customer_entity.get(db, entity_id)
        if not db_entity or db_entity.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer entity not found or does not belong to your customer.")
        
        # FIX: Call get_with_relations with positional argument for customer_id
        customer_of_entity = crud_customer.get_with_relations(db, customer_id)
        if customer_of_entity and not customer_of_entity.subscription_plan.can_multi_entity:
            active_entities_count = db.query(CustomerEntity).filter(
                CustomerEntity.customer_id == customer_id,
                CustomerEntity.is_deleted == False,
                CustomerEntity.is_active == True,
                CustomerEntity.id != entity_id
            ).count()
            if active_entities_count == 0:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Cannot delete or deactivate the last active entity for a customer on a single-entity plan."
                )

        deleted_entity = crud_customer_entity.soft_delete(db, db_entity, user_id=corporate_admin_context.user_id)
        
        return deleted_entity
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": db_entity.entity_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": db_entity.entity_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.post("/customer-entities/{entity_id}/restore", response_model=CustomerEntityOut, dependencies=[Depends(check_for_read_only_mode)])
def restore_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_entity:edit")),
    request: Request = None
):
    client_host = get_client_ip if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Legal entity setup")

    try:
        db_entity = db.query(CustomerEntity).filter(
            CustomerEntity.id == entity_id, 
            CustomerEntity.customer_id == customer_id,
            CustomerEntity.is_deleted == True 
        ).first()

        if not db_entity:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, 
                detail="Customer entity not found or not in a soft-deleted state, or does not belong to your customer."
            )
        
        # FIX: Call get_with_relations with positional argument for customer_id
        customer_of_entity = crud_customer.get_with_relations(db, customer_id)
        if customer_of_entity and not customer_of_entity.subscription_plan.can_multi_entity:
            active_entities_count = db.query(CustomerEntity).filter(
                CustomerEntity.customer_id == customer_id,
                CustomerEntity.is_deleted == False,
                CustomerEntity.is_active == True,
                CustomerEntity.id != entity_id
            ).count()
            if active_entities_count >= 1:
                logger.debug(f"Not reactivating entity ID {db_entity.id} during restore due to single-entity plan limit.")
                restored_entity = crud_customer_entity.restore(db, db_entity, user_id=corporate_admin_context.user_id)
                restored_entity.is_active = False
                db.add(restored_entity)
                
                log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_INACTIVE", entity_type="CustomerEntity", entity_id=restored_entity.id, details={"entity_name": restored_entity.entity_name, "reason": "Single-entity plan limit met"}, customer_id=customer_id, ip_address=client_host)
                return restored_entity
                
        restored_entity = crud_customer_entity.restore(db, db_entity, user_id=corporate_admin_context.user_id)
        
        return restored_entity
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": db_entity.entity_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="CustomerEntity", entity_id=entity_id, details={"entity_name": db_entity.entity_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

# --- User Management (within Corporate Admin's customer scope) ---
@router.post("/users/", response_model=UserOut, status_code=status.HTTP_201_CREATED, dependencies=[Depends(check_for_read_only_mode)])
async def create_user(
    user_in: UserCreateCorporateAdmin,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:create")),
    request: Request = None
):
    """
    Allows a Corporate Admin to create a new user under their customer organization.
    Enforces subscription plan limits and prevents assignment of the SYSTEM_OWNER role.
    Dispatches a private single-use 24-hour activation link with save_copy=False (SendOnly).
    """
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(
        db,
        customer_id,
        "User & role management (to invite up to 3 teammates, use Invite Colleague on Trial Home)",
    )

    log_details = {"email": user_in.email, "customer_id": customer_id}

    try:
        customer_check = crud_customer.get_with_relations(db, customer_id)
        if not customer_check:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found or is deleted.")
        
        # Limit enforcement is handled entirely within crud_user.create_user_by_corporate_admin

        if user_in.role == UserRole.SYSTEM_OWNER:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Corporate Admins cannot create users with 'SYSTEM_OWNER' role.")

        # In Zero-Touch mode, password setting is prohibited from corporate admin side
        user_in.password = None

        db_user = crud_user.create_user_by_corporate_admin(db, user_in, customer_id, corporate_admin_context.user_id)
        
        # Dispatch private SendOnly activation email to the newly created user
        from app.services.customer_onboarding_service import send_corporate_admin_activation_email
        try:
            await send_corporate_admin_activation_email(db, db_user, customer_check.name, request=request)
        except Exception as email_err:
            logger.error(f"Failed to dispatch activation email to user {db_user.email}: {email_err}", exc_info=True)

        return db_user
    except HTTPException as e:
        db.rollback()
        log_details["reason"] = str(e.detail)
        try:
            log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="User", entity_id=None, details=log_details, customer_id=customer_id, ip_address=client_host)
        except Exception:
            pass
        raise
    except Exception as e:
        db.rollback()
        log_details["reason"] = str(e)
        try:
            log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="User", entity_id=None, details=log_details, customer_id=customer_id, ip_address=client_host)
        except Exception:
            pass
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.get("/users/", response_model=List[UserOut], dependencies=[Depends(check_subscription_status)])
def list_users(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:view"))
):
    customer_id = corporate_admin_context.customer_id
    users = crud_user.get_users_by_customer_id(db, customer_id)
    return users

@router.get("/users/{user_id}", response_model=UserOut, dependencies=[Depends(check_subscription_status)])
def read_user(
    user_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:view"))
):
    db_user = db.query(User).options(
        selectinload(User.entity_associations).selectinload(UserCustomerEntityAssociation.customer_entity)
    ).filter(
        User.id == user_id,
        User.customer_id == corporate_admin_context.customer_id,
        User.is_deleted == False
    ).first()

    if not db_user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or does not belong to your organization.")
    return db_user

@router.put("/users/{user_id}", response_model=UserOut, dependencies=[Depends(check_for_read_only_mode)])
def update_user(
    user_id: int, 
    user_in: UserUpdateCorporateAdmin, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    # FIX: Call the function with (request)
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "User & role management")

    try:
        db_user = db.query(User).filter(
            User.id == user_id, 
            User.is_deleted == False
        ).first()
        if not db_user:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or is deleted.")

        updated_user = crud_user.update_user_by_corporate_admin(db, db_user, user_in, customer_id, corporate_admin_context.user_id)
        
        return updated_user
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="User", entity_id=user_id, details={"email": user_in.email, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="User", entity_id=user_id, details={"email": user_in.email, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.delete("/users/{user_id}", response_model=UserOut, dependencies=[Depends(check_for_read_only_mode)])
def delete_user(
    user_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:delete")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "User & role management")

    try:
        db_user = db.query(User).filter(
            User.id == user_id, 
            User.is_deleted == False
        ).first()
        if not db_user or db_user.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or does not belong to your organization.")
        
        if db_user.role == UserRole.CORPORATE_ADMIN and db_user.id != corporate_admin_context.user_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot delete other Corporate Admins.")
        if db_user.id == corporate_admin_context.user_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot delete your own user account.")

        deleted_user = crud_user.soft_delete(db, db_user, user_id=corporate_admin_context.user_id)
        
        return deleted_user
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="User", entity_id=user_id, details={"email": db_user.email, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="User", entity_id=user_id, details={"email": db_user.email, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


@router.post("/users/{user_id}/restore", response_model=UserOut, dependencies=[Depends(check_for_read_only_mode)])
def restore_user(
    user_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "User & role management")

    try:
        db_user = db.query(User).filter(
            User.id == user_id, 
            User.customer_id == customer_id,
            User.is_deleted == True 
        ).first()

        if not db_user:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, 
                detail="User not found or not in a soft-deleted state, or does not belong to your organization."
            )

        restored_user = crud_user.restore(db, db_user, user_id=corporate_admin_context.user_id)
        
        return restored_user
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="User", entity_id=user_id, details={"email": db_user.email, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="User", entity_id=user_id, details={"email": db_user.email, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


@router.post("/users/{user_id}/resend-invitation", dependencies=[Depends(check_for_read_only_mode)])
async def resend_user_invitation(
    user_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    """
    Resends a private single-use 24-hour activation invitation to a user within the corporate admin's customer organization.
    Dispatches with SendOnly (save_copy=False) so credentials remain 100% private to the user.
    """
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "User & role management")

    db_user = db.query(User).filter(
        User.id == user_id,
        User.customer_id == customer_id,
        User.is_deleted == False
    ).first()
    if not db_user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or does not belong to your organization.")

    customer = crud_customer.get(db, customer_id)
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


# --- LG Category Management (within Corporate Admin's customer scope) ---
# All write operations must use check_for_read_only_mode
# --- LG Category Management (within Corporate Admin's customer scope) ---
def _get_customer_lg_counts_by_category(db: Session, customer_id: int) -> Dict[int, int]:
    rows = (
        db.query(models.LGRecord.lg_category_id, func.count(models.LGRecord.id))
        .filter(
            models.LGRecord.customer_id == customer_id,
            models.LGRecord.is_deleted == False,
        )
        .group_by(models.LGRecord.lg_category_id)
        .all()
    )
    return {cat_id: int(cnt) for cat_id, cnt in rows if cat_id is not None}


def _serialize_lg_category_for_customer(
    cat: LGCategory,
    customer_name: str,
    effective_default_id: Optional[int],
    lg_counts_map: Dict[int, int],
) -> LGCategoryOut:
    entities_out = [
        CustomerEntityOut.model_validate(assoc.customer_entity)
        for assoc in (cat.entity_associations or [])
        if assoc.customer_entity and not assoc.customer_entity.is_deleted
    ] if cat.customer_id is not None else []
    out = LGCategoryOut.model_validate(cat)
    out.customer_name = customer_name if cat.customer_id is not None else "System Default"
    out.entities_with_access = entities_out
    out.is_default = bool(effective_default_id is not None and cat.id == effective_default_id)
    out.lg_count = int(lg_counts_map.get(cat.id, 0))
    return out


# All write operations must use check_for_read_only_mode
@router.post("/lg-categories/", response_model=LGCategoryOut, status_code=status.HTTP_201_CREATED, dependencies=[Depends(check_for_read_only_mode)])
def create_lg_category(
    lg_category_in: LGCategoryCreate, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:create")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    # CRITICAL FIX: Explicitly set the customer_id from the authenticated user's context.
    # This prevents the category from being created as a system-wide (NULL customer_id) category.
    lg_category_in.customer_id = customer_id
    
    try:
        db_lg_category = crud_lg_category.create(db, obj_in=lg_category_in, user_id=corporate_admin_context.user_id)

        customer_name = db.query(models.Customer.name).filter(models.Customer.id == customer_id).scalar() or "Unknown Customer"
        effective_default = crud_lg_category.get_effective_default_category(db, customer_id)
        lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)

        return _serialize_lg_category_for_customer(
            db_lg_category,
            customer_name=customer_name,
            effective_default_id=effective_default.id if effective_default else None,
            lg_counts_map=lg_counts_map,
        )
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="LGCategory", entity_id=None, details={"name": lg_category_in.name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE_FAILED", entity_type="LGCategory", entity_id=None, details={"name": lg_category_in.name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"An unexpected error occurred: {e}")

# In api/v1/endpoints/corporate_admin.py

@router.get("/lg-categories/", response_model=List[LGCategoryOut], dependencies=[Depends(check_subscription_status)])
def list_lg_categories(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:view")),
    include_deleted: Optional[bool] = Query(False)
):
    customer_id = corporate_admin_context.customer_id
    
    # Logic to fetch all categories for the customer, including deleted ones if the flag is True
    all_categories_from_db_query = db.query(LGCategory).filter(
        (LGCategory.customer_id == customer_id) | (LGCategory.customer_id.is_(None))
    ).options(
        selectinload(LGCategory.entity_associations).selectinload(
            LGCategoryCustomerEntityAssociation.customer_entity
        )
    )
    if not include_deleted:
        all_categories_from_db_query = all_categories_from_db_query.filter(LGCategory.is_deleted == False)

    all_categories_from_db = all_categories_from_db_query.all()
    
    customer = crud_customer.get(db, customer_id)
    customer_name = customer.name if customer else "Unknown Customer"
    effective_default = crud_lg_category.get_effective_default_category(db, customer_id)
    effective_default_id = effective_default.id if effective_default else None
    lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)

    all_categories = [
        _serialize_lg_category_for_customer(
            cat,
            customer_name=customer_name,
            effective_default_id=effective_default_id,
            lg_counts_map=lg_counts_map,
        )
        for cat in all_categories_from_db
    ]

    all_categories.sort(key=lambda x: (0 if x.customer_id is None else 1, x.name.lower()))
    return all_categories

@router.get("/lg-categories/{category_id}", response_model=LGCategoryOut, dependencies=[Depends(check_subscription_status)])
def read_lg_category(
    category_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:view"))
):
    customer_id = corporate_admin_context.customer_id
    
    db_lg_category = crud_lg_category.get_for_customer(db, category_id, customer_id)

    if not db_lg_category:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Category not found or not accessible.")
    
    customer_name = db_lg_category.customer.name if db_lg_category.customer_id and db_lg_category.customer else "System Default"
    effective_default = crud_lg_category.get_effective_default_category(db, customer_id)
    lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)

    return _serialize_lg_category_for_customer(
        db_lg_category,
        customer_name=customer_name,
        effective_default_id=effective_default.id if effective_default else None,
        lg_counts_map=lg_counts_map,
    )

@router.post("/lg-categories/clear-default", response_model=Dict[str, Any], dependencies=[Depends(check_for_read_only_mode)])
def clear_default_lg_category(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:edit")),
):
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    crud_lg_category.set_customer_default_category(
        db, customer_id=customer_id, category_id=None, user_id=corporate_admin_context.user_id
    )
    return {"message": "Customer default LG category cleared."}

@router.post("/lg-categories/{category_id}/set-default", response_model=LGCategoryOut, dependencies=[Depends(check_for_read_only_mode)])
def set_default_lg_category(
    category_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:edit")),
):
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    cat = crud_lg_category.set_customer_default_category(
        db, customer_id=customer_id, category_id=category_id, user_id=corporate_admin_context.user_id
    )
    customer = crud_customer.get(db, customer_id)
    customer_name = customer.name if customer else "Unknown Customer"
    lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)
    return _serialize_lg_category_for_customer(
        cat,
        customer_name=customer_name,
        effective_default_id=cat.id if cat else None,
        lg_counts_map=lg_counts_map,
    )

@router.put("/lg-categories/{category_id}", response_model=LGCategoryOut, dependencies=[Depends(check_for_read_only_mode)])
def update_lg_category(
    category_id: int, 
    lg_category_in: LGCategoryUpdate, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:edit")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    try:
        db_lg_category = crud_lg_category.get(db, id=category_id)
        if not db_lg_category or db_lg_category.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Category not found or does not belong to your customer.")
        
        updated_lg_category = crud_lg_category.update(db, db_lg_category, lg_category_in, corporate_admin_context.user_id)
        
        customer = crud_customer.get(db, customer_id)
        customer_name = customer.name if customer else "Unknown Customer"
        effective_default = crud_lg_category.get_effective_default_category(db, customer_id)
        lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)
        
        return _serialize_lg_category_for_customer(
            updated_lg_category,
            customer_name=customer_name,
            effective_default_id=effective_default.id if effective_default else None,
            lg_counts_map=lg_counts_map,
        )
    except HTTPException as e:
        # FIX: Use getattr to safely access `lg_category_in.name`
        category_name = getattr(lg_category_in, 'name', 'N/A')
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": category_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        # FIX: Use getattr to safely access `lg_category_in.name`
        category_name = getattr(lg_category_in, 'name', 'N/A')
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": category_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.delete("/lg-categories/{category_id}", response_model=LGCategoryOut, dependencies=[Depends(check_for_read_only_mode)])
def delete_lg_category(
    category_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:delete")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    db_lg_category = None
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    try:
        db_lg_category = crud_lg_category.get(db, id=category_id)
        if not db_lg_category or db_lg_category.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Category not found or does not belong to your customer.")
        
        deleted_lg_category = crud_lg_category.soft_delete(db, db_lg_category, corporate_admin_context.user_id)
        
        customer = crud_customer.get(db, customer_id)
        customer_name = customer.name if customer else "Unknown Customer"
        
        out = LGCategoryOut.model_validate(deleted_lg_category)
        out.customer_name = customer_name
        out.entities_with_access = []
        out.is_default = False
        out.lg_count = 0
        return out
    except HTTPException as e:
        cat_name = db_lg_category.name if db_lg_category else "N/A"
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": cat_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        cat_name = db_lg_category.name if db_lg_category else "N/A"
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": cat_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.post("/lg-categories/{category_id}/restore", response_model=LGCategoryOut, dependencies=[Depends(check_for_read_only_mode)])
def restore_lg_category(
    category_id: int, 
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("corporate_category:edit")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    db_lg_category = None
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "LG category & escalation routing setup")

    try:
        db_lg_category = db.query(LGCategory).filter(
            LGCategory.id == category_id, 
            LGCategory.customer_id == customer_id,
            LGCategory.is_deleted == True 
        ).first()

        if not db_lg_category:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, 
                detail="LG Category not found or not in a soft-deleted state, or does not belong to your customer."
            )
        
        restored_lg_category = crud_lg_category.restore(db, db_lg_category, corporate_admin_context.user_id)
        
        customer = crud_customer.get(db, customer_id)
        customer_name = customer.name if customer else "Unknown Customer"
        effective_default = crud_lg_category.get_effective_default_category(db, customer_id)
        lg_counts_map = _get_customer_lg_counts_by_category(db, customer_id)
        
        return _serialize_lg_category_for_customer(
            restored_lg_category,
            customer_name=customer_name,
            effective_default_id=effective_default.id if effective_default else None,
            lg_counts_map=lg_counts_map,
        )
    except HTTPException as e:
        cat_name = db_lg_category.name if db_lg_category else "N/A"
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": cat_name, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        cat_name = db_lg_category.name if db_lg_category else "N/A"
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"name": cat_name, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

# --- Customer Configuration Management (Corporate Admin) ---
# All write operations must use check_for_read_only_mode
@router.get("/customer-configurations/", response_model=List[CustomerConfigurationOut], dependencies=[Depends(check_subscription_status)])
def read_customer_configurations(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_config:view"))
):
    customer_id = corporate_admin_context.customer_id
    configs = crud_customer_configuration.get_all_customer_configs_for_customer(
        db,
        customer_id,
        allowed_scopes=[ConfigScope.CUSTOMER_CONFIGURABLE],
        include_cbe_benchmarks=True,
    )
    return configs

# app/api/v1/endpoints/corporate_admin.py

@router.put("/customer-configurations/{global_config_key}", response_model=CustomerConfigurationOut, dependencies=[Depends(check_for_read_only_mode)])
def update_customer_configuration(
    global_config_key: str,
    config_in: CustomerConfigurationUpdate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("customer_config:edit")),
    request: Request = None
):
    """
    Updates or Creates a customer configuration. Uses a robust lookup mechanism 
    to handle newly added ENUM keys that may cause ORM issues.
    Multi-admin: requires dual-control approval via AdminChangeRequest.
    """
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "System settings & governance timers")

    key_for_db = global_config_key.upper()

    # 0. Prevent editing official CBE policy rates
    if key_for_db in ["CBE_OVERNIGHT_LENDING_RATE", "CBE_OVERNIGHT_DEPOSIT_RATE", "CBE_MID_CORRIDOR_RATE"]:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Central Bank of Egypt (CBE) benchmark interest rates are automatically synchronized from official sources and cannot be manually modified."
        )

    try:
        # 1. Validation: Convert the string key to the Enum instance (This is necessary for the next check)
        config_key_enum = GlobalConfigKey(key_for_db)
        
        # 2. Look up the Global Configuration record
        global_config = None
        
        # Try original method first (most compatible with existing code)
        try:
             # Your original line which fails for new keys:
             global_config = crud_global_configuration.get_by_key(db, config_key_enum) 
        except Exception:
             # If the original fails, use the robust string lookup
             global_config = crud_global_configuration.get_by_key_string_only(db, key_for_db)
        
        if not global_config:
            # If the key is not found in the GLOBAL table, it's a true 404.
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Global configuration key not found.")

        if resolve_config_scope(global_config) != ConfigScope.CUSTOMER_CONFIGURABLE:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Configuration '{key_for_db}' is managed by the System Owner and cannot be modified by Corporate Administrators."
            )

        # 3. --- VALIDATION: Check Bucket Access ---
        if global_config_key == GlobalConfigKey.STORAGE_BUCKET_NAME:
            # Run the async check synchronously since this endpoint is synchronous
            has_access = asyncio.run(_check_bucket_access(config_in.configured_value))
            if not has_access:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Access Denied: The system cannot access the bucket '{config_in.configured_value}'. Please ensure the Service Account has 'Storage Object Admin' permissions."
                )
        # ---------------------------------------

        # 3b. --- VALIDATION: Quotation Acceptance Governance Invariants ---
        if key_for_db == "AUTO_ACCEPT_SINGLE_QUOTE" and str(config_in.configured_value).strip().lower() in ("true", "1"):
            def_act_cfg = crud_customer_configuration.get_customer_config_or_global_fallback(
                db, customer_id, GlobalConfigKey.QUOTATION_ACCEPTANCE_DEFAULT_ACTION
            )
            def_act = (def_act_cfg.get("effective_value") if def_act_cfg else "AUTO_REJECT") or "AUTO_REJECT"
            if str(def_act).strip().upper() in ("AUTO_REJECT", "REJECT", "FALSE", "0"):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="AUTO_ACCEPT_SINGLE_QUOTE cannot be set to true when QUOTATION_ACCEPTANCE_DEFAULT_ACTION is set to AUTO_REJECT."
                )

        # 3c. --- AUDIT: Record Legal Consent Acknowledgment ---
        if (
            (key_for_db == "QUOTATION_ACCEPTANCE_DEFAULT_ACTION" and str(config_in.configured_value).strip().upper() in ("AUTO_ACCEPT", "TRUE", "ACCEPT")) or
            (key_for_db == "AUTO_ACCEPT_SINGLE_QUOTE" and str(config_in.configured_value).strip().lower() in ("true", "1"))
        ):
            log_action(
                db,
                user_id=corporate_admin_context.user_id,
                action_type="QUOTATION_LEGAL_CONSENT_ACKNOWLEDGED",
                entity_type="CustomerConfiguration",
                entity_id=None,
                details={
                    "config_key": key_for_db,
                    "configured_value": config_in.configured_value,
                    "consent_notice": (
                        "Notice of Administrative Delegation: Enabling automated execution is strictly a procedural delegation "
                        "of executing the acceptance action upon countdown expiry. The corporate organization retains full and sole "
                        "commercial, financial, and legal responsibility for all trade executions, counterparty selections, and price exposure."
                    ),
                    "user_id": corporate_admin_context.user_id,
                    "user_email": getattr(corporate_admin_context, "email", None),
                    "ip_address": client_host
                },
                customer_id=customer_id,
                ip_address=client_host
            )

        # 4. Capture old value for audit
        existing_customer_config = crud_customer_configuration.get_by_customer_and_global_config_id(
            db, customer_id=customer_id, global_config_id=global_config.id
        )
        old_value = existing_customer_config.configured_value if existing_customer_config else global_config.value_default

        # 5. Use dual-control governance
        from app.core.governance import create_governed_change
        from app.api.v1.endpoints.issuance.base import _apply_admin_change

        change_payload = {
            "global_config_key": key_for_db,
            "global_config_id": global_config.id,
            "configured_value": config_in.configured_value,
            "old_value": old_value,
        }

        change_req, auto_approved = create_governed_change(
            db, customer_id, corporate_admin_context.user_id,
            "CUSTOMER_CONFIG_UPDATE", change_payload,
            apply_fn=_apply_admin_change,
        )

        if auto_approved:
            # Single-admin: already applied — reload and return the config
            db_customer_config = crud_customer_configuration.get_by_customer_and_global_config_id(
                db, customer_id=customer_id, global_config_id=global_config.id
            )

            response_data = CustomerConfigurationOut(
                id=db_customer_config.id,
                customer_id=db_customer_config.customer_id,
                global_config_id=db_customer_config.global_config_id,
                configured_value=db_customer_config.configured_value,
                global_config_key=db_customer_config.global_configuration.key.value,
                effective_value=db_customer_config.configured_value,
                global_value_default=db_customer_config.global_configuration.value_default,
                global_value_min=db_customer_config.global_configuration.value_min,
                global_value_max=db_customer_config.global_configuration.value_max,
                global_unit=db_customer_config.global_configuration.unit,
                global_description=db_customer_config.global_configuration.description,
                global_module_tags=db_customer_config.global_configuration.module_tags,
                global_config_scope=resolve_config_scope(db_customer_config.global_configuration),
                created_at=db_customer_config.created_at,
                updated_at=db_customer_config.updated_at,
                is_deleted=db_customer_config.is_deleted,
                deleted_at=db_customer_config.deleted_at
            )
            return response_data

        # Multi-admin: return 202 — change is pending approval
        from fastapi.responses import JSONResponse
        return JSONResponse(
            status_code=202,
            content={
                "message": "Configuration change submitted for approval by a second administrator.",
                "change_request_id": change_req.id,
                "status": "PENDING",
                "config_key": key_for_db,
                "new_value": config_in.configured_value,
            }
        )
    
    # 6. Log and Handle Exceptions
    except ValueError as e:
        # This catches failure to instantiate GlobalConfigKey for new keys if constants.py is stale
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerConfiguration", entity_id=None, details={"key": global_config_key, "customer_id": customer_id, "reason": f"Key not recognized by Python Enum: {e}"}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Configuration key '{global_config_key}' is invalid or not recognized.")
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerConfiguration", entity_id=None, details={"key": global_config_key, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerConfiguration", entity_id=None, details={"key": global_config_key, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

# --- Customer Email Settings Management (Corporate Admin) (NEW SECTION) ---
@router.post("/email-settings/test")
def test_email_settings_connection(
    test_in: CustomerEmailSettingUpdate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage")),
):
    """
    Tests SMTP and IMAP connections with the provided settings.
    If password is omitted in update, uses the existing encrypted password.
    """
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Corporate SMTP & IMAP email server settings")

    existing_settings = crud_customer_email_setting.get_by_customer_id(db, customer_id)

    from app.core.email_service import verify_smtp_connection, verify_imap_connection
    from app.core.encryption import decrypt_data

    smtp_host = test_in.smtp_host or (existing_settings.smtp_host if existing_settings else "")
    smtp_port = test_in.smtp_port or (existing_settings.smtp_port if existing_settings else 587)
    smtp_username = test_in.smtp_username or (existing_settings.smtp_username if existing_settings else "")
    smtp_password = test_in.smtp_password
    if not smtp_password and existing_settings and existing_settings.smtp_password_encrypted:
        try:
            smtp_password = decrypt_data(existing_settings.smtp_password_encrypted)
        except Exception:
            pass

    if not smtp_host or not smtp_username or not smtp_password:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="SMTP host, username, and password are required to test connection."
        )

    # 1. Test SMTP
    ok_smtp, cat_smtp, err_smtp = verify_smtp_connection(smtp_host, smtp_port, smtp_username, smtp_password, customer_id=customer_id)
    if not ok_smtp:
        if cat_smtp in ("AUTH_ERROR", "LOCKED"):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=err_smtp
            )
        # Network timeout / unreachable
        return {
            "status": "warning",
            "category": "NETWORK_ERROR",
            "message": f"{err_smtp}. Automatic fallback to generic system email is enabled to ensure delivery."
        }

    # 2. Test IMAP if active
    imap_active = test_in.imap_is_active if test_in.imap_is_active is not None else (existing_settings.imap_is_active if existing_settings else False)
    if imap_active:
        imap_host = test_in.imap_host or (existing_settings.imap_host if existing_settings else "")
        imap_port = test_in.imap_port or (existing_settings.imap_port if existing_settings else 993)
        imap_username = test_in.imap_username or (existing_settings.imap_username if existing_settings else smtp_username)
        imap_password = test_in.imap_password
        if not imap_password and existing_settings and existing_settings.imap_password_encrypted:
            try:
                imap_password = decrypt_data(existing_settings.imap_password_encrypted)
            except Exception:
                pass
        if not imap_password:
            imap_password = smtp_password

        use_ssl = test_in.imap_use_ssl if test_in.imap_use_ssl is not None else (existing_settings.imap_use_ssl if existing_settings else True)

        if not imap_host or not imap_username or not imap_password:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="IMAP host, username, and password are required when Smart Inbox IMAP is active."
            )

        ok_imap, cat_imap, err_imap = verify_imap_connection(imap_host, imap_port, imap_username, imap_password, use_ssl=use_ssl, customer_id=customer_id)
        if not ok_imap:
            if cat_imap in ("AUTH_ERROR", "LOCKED"):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=err_imap
                )
            return {
                "status": "warning",
                "category": "NETWORK_ERROR",
                "message": f"SMTP confirmed, but {err_imap}"
            }

    return {"status": "success", "message": "Email settings verified successfully! Connection and credentials confirmed."}


@router.post("/email-settings/", response_model=CustomerEmailSettingOut, status_code=status.HTTP_201_CREATED, dependencies=[Depends(check_for_read_only_mode)])
def create_customer_email_settings(
    settings_in: CustomerEmailSettingCreate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Corporate SMTP & IMAP email server settings")

    try:
        from app.core.encryption import encrypt_data
        from app.core.email_service import verify_smtp_connection, verify_imap_connection
        from app.models import CustomerEmailSetting

        # 0. Check connection before saving if active - protect against bad passwords/AD lockout!
        if settings_in.is_active:
            ok_smtp, cat_smtp, err_smtp = verify_smtp_connection(
                settings_in.smtp_host,
                settings_in.smtp_port,
                settings_in.smtp_username,
                settings_in.smtp_password,
                customer_id=customer_id
            )
            if not ok_smtp:
                if cat_smtp in ("AUTH_ERROR", "LOCKED"):
                    # Strictly block saving invalid credentials that could lock corporate AD accounts
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Cannot save settings. {err_smtp}"
                    )
                if not getattr(settings_in, "allow_fallback_on_unreachable", True):
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Cannot save settings. {err_smtp}"
                    )
                logger.warning(f"Customer {customer_id}: SMTP verification timed out ({err_smtp}). Proceeding with save because generic global fallback is active.")

            if settings_in.imap_is_active and settings_in.imap_host:
                imap_pass = settings_in.imap_password or settings_in.smtp_password
                imap_user = settings_in.imap_username or settings_in.smtp_username
                ok_imap, cat_imap, err_imap = verify_imap_connection(
                    settings_in.imap_host,
                    settings_in.imap_port,
                    imap_user,
                    imap_pass,
                    use_ssl=settings_in.imap_use_ssl,
                    customer_id=customer_id
                )
                if not ok_imap:
                    if cat_imap in ("AUTH_ERROR", "LOCKED"):
                        raise HTTPException(
                            status_code=status.HTTP_400_BAD_REQUEST,
                            detail=f"Cannot save settings. {err_imap}"
                        )
                    if not getattr(settings_in, "allow_fallback_on_unreachable", True):
                        raise HTTPException(
                            status_code=status.HTTP_400_BAD_REQUEST,
                            detail=f"Cannot save settings. {err_imap}"
                        )
                    logger.warning(f"Customer {customer_id}: IMAP verification timed out ({err_imap}). Proceeding with save.")

        # 1. Check for existing settings (including soft-deleted)
        existing_settings = db.query(CustomerEmailSetting).filter(
            CustomerEmailSetting.customer_id == customer_id
        ).first()

        # 2. Apply passwords immediately (encrypt and store on the record)
        smtp_enc = encrypt_data(settings_in.smtp_password)
        imap_enc = encrypt_data(settings_in.imap_password) if settings_in.imap_password else smtp_enc

        if existing_settings:
            existing_settings.smtp_password_encrypted = smtp_enc
            existing_settings.imap_password_encrypted = imap_enc
            existing_settings.is_deleted = False
            db.add(existing_settings)
            db.flush()
        else:
            # Create a record with encrypted passwords
            existing_settings = CustomerEmailSetting(
                customer_id=customer_id,
                smtp_host=settings_in.smtp_host,
                smtp_port=settings_in.smtp_port,
                smtp_username=settings_in.smtp_username,
                smtp_password_encrypted=smtp_enc,
                sender_email=settings_in.sender_email,
                sender_display_name=settings_in.sender_display_name,
                is_active=settings_in.is_active,
                imap_host=settings_in.imap_host,
                imap_port=settings_in.imap_port,
                imap_username=settings_in.imap_username,
                imap_password_encrypted=imap_enc,
                imap_use_ssl=settings_in.imap_use_ssl,
                imap_inbox_folder=settings_in.imap_inbox_folder or "INBOX",
                imap_processed_folder=settings_in.imap_processed_folder or "Processed",
                imap_is_active=settings_in.imap_is_active,
            )
            db.add(existing_settings)
            db.flush()

        # 3. Build non-password fields for governance
        non_password_values = {
            "smtp_host": settings_in.smtp_host,
            "smtp_port": settings_in.smtp_port,
            "smtp_username": settings_in.smtp_username,
            "sender_email": settings_in.sender_email,
            "sender_display_name": settings_in.sender_display_name,
            "is_active": settings_in.is_active,
            "imap_host": settings_in.imap_host,
            "imap_port": settings_in.imap_port,
            "imap_username": settings_in.imap_username,
            "imap_use_ssl": settings_in.imap_use_ssl,
            "imap_inbox_folder": settings_in.imap_inbox_folder or "INBOX",
            "imap_processed_folder": settings_in.imap_processed_folder or "Processed",
            "imap_is_active": settings_in.imap_is_active,
        }

        # 4. Dual-control governance
        from app.core.governance import create_governed_change
        from app.api.v1.endpoints.issuance.base import _apply_admin_change

        change_payload = {
            "setting_id": existing_settings.id,
            "new_value": non_password_values,
        }

        change_req, auto_approved = create_governed_change(
            db, customer_id, corporate_admin_context.user_id,
            "EMAIL_SETTINGS_CREATE", change_payload,
            apply_fn=_apply_admin_change,
        )

        if auto_approved:
            db.refresh(existing_settings)
            return existing_settings

        # Multi-admin: return 202
        from fastapi.responses import JSONResponse
        return JSONResponse(
            status_code=202,
            content={
                "message": "Email settings creation submitted for approval by a second administrator. Credentials have been verified and securely stored.",
                "change_request_id": change_req.id,
                "status": "PENDING",
            }
        )
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE/UPDATE_FAILED", entity_type="CustomerEmailSetting", entity_id=None, details={"customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="CREATE/UPDATE_FAILED", entity_type="CustomerEmailSetting", entity_id=None, details={"customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.get("/email-settings/", response_model=Optional[CustomerEmailSettingOut], dependencies=[Depends(check_subscription_status)])
def get_customer_email_settings(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage"))
):
    customer_id = corporate_admin_context.customer_id
    settings = crud_customer_email_setting.get_by_customer_id(db, customer_id)

    # NEW: Add a check to ensure the returned settings are valid and not soft-deleted.
    if settings and not settings.is_deleted and settings.smtp_host and settings.sender_email and settings.smtp_username and settings.smtp_password_encrypted:
        return settings
    
    return None

@router.put("/email-settings/{setting_id}", response_model=CustomerEmailSettingOut, dependencies=[Depends(check_for_read_only_mode)])
def update_customer_email_settings(
    setting_id: int,
    settings_in: CustomerEmailSettingUpdate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Corporate SMTP & IMAP email server settings")

    try:
        from app.core.encryption import encrypt_data, decrypt_data
        from app.core.email_service import verify_smtp_connection, verify_imap_connection

        db_settings = crud_customer_email_setting.get(db, setting_id)
        if not db_settings or db_settings.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Email settings not found or do not belong to your customer.")

        update_data = settings_in.model_dump(exclude_unset=True)
        allow_fallback = update_data.pop("allow_fallback_on_unreachable", True)

        # 0. Check connection before saving if active - do NOT save if not confirmed!
        is_active = update_data.get("is_active", db_settings.is_active)
        if is_active:
            smtp_host = update_data.get("smtp_host", db_settings.smtp_host)
            smtp_port = update_data.get("smtp_port", db_settings.smtp_port)
            smtp_user = update_data.get("smtp_username", db_settings.smtp_username)
            smtp_pass = update_data.get("smtp_password")
            if not smtp_pass and db_settings.smtp_password_encrypted:
                try:
                    smtp_pass = decrypt_data(db_settings.smtp_password_encrypted)
                except Exception:
                    pass

            ok_smtp, cat_smtp, err_smtp = verify_smtp_connection(smtp_host, smtp_port, smtp_user, smtp_pass, customer_id=customer_id)
            if not ok_smtp:
                if cat_smtp in ("AUTH_ERROR", "LOCKED"):
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Cannot save settings. {err_smtp}"
                    )
                if not allow_fallback:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Cannot save settings. {err_smtp}"
                    )
                logger.warning(f"Customer {customer_id}: SMTP verification timed out or unreachable ({err_smtp}). Proceeding with save (fallback to generic email enabled).")

            imap_active = update_data.get("imap_is_active", db_settings.imap_is_active)
            if imap_active:
                imap_host = update_data.get("imap_host", db_settings.imap_host)
                imap_port = update_data.get("imap_port", db_settings.imap_port)
                imap_user = update_data.get("imap_username", db_settings.imap_username) or smtp_user
                imap_pass = update_data.get("imap_password")
                if not imap_pass and db_settings.imap_password_encrypted:
                    try:
                        imap_pass = decrypt_data(db_settings.imap_password_encrypted)
                    except Exception:
                        pass
                if not imap_pass:
                    imap_pass = smtp_pass
                use_ssl = update_data.get("imap_use_ssl", db_settings.imap_use_ssl if db_settings.imap_use_ssl is not None else True)

                if imap_host:
                    ok_imap, cat_imap, err_imap = verify_imap_connection(imap_host, imap_port, imap_user, imap_pass, use_ssl=use_ssl, customer_id=customer_id)
                    if not ok_imap:
                        if cat_imap in ("AUTH_ERROR", "LOCKED"):
                            raise HTTPException(
                                status_code=status.HTTP_400_BAD_REQUEST,
                                detail=f"Cannot save settings. {err_imap}"
                            )
                        if not allow_fallback:
                            raise HTTPException(
                                status_code=status.HTTP_400_BAD_REQUEST,
                                detail=f"Cannot save settings. {err_imap}"
                            )
                        logger.warning(f"Customer {customer_id}: IMAP verification timed out or unreachable ({err_imap}). Proceeding with save.")

        # 1. Passwords are ALWAYS applied immediately (never stored in change_payload)
        if "smtp_password" in update_data and update_data["smtp_password"] is not None:
            db_settings.smtp_password_encrypted = encrypt_data(update_data["smtp_password"])
            del update_data["smtp_password"]
            db.add(db_settings)
            db.flush()

        if "imap_password" in update_data and update_data["imap_password"] is not None:
            db_settings.imap_password_encrypted = encrypt_data(update_data["imap_password"])
            del update_data["imap_password"]
            db.add(db_settings)
            db.flush()

        # 2. Collect non-password fields that changed
        non_password_fields = (
            "smtp_host", "smtp_port", "smtp_username", "sender_email", "sender_display_name", "is_active",
            "imap_host", "imap_port", "imap_username", "imap_use_ssl", "imap_inbox_folder", "imap_processed_folder", "imap_is_active"
        )
        changed_fields = {}
        old_fields = {}
        for field in non_password_fields:
            if field in update_data:
                old_val = getattr(db_settings, field, None)
                new_val = update_data[field]
                if old_val != new_val:
                    changed_fields[field] = new_val
                    old_fields[field] = old_val

        # 3. If no non-password changes, return current settings (password was already applied)
        if not changed_fields:
            db.commit()
            db.refresh(db_settings)
            return db_settings

        # 4. Dual-control governance for non-password fields
        from app.core.governance import create_governed_change
        from app.api.v1.endpoints.issuance.base import _apply_admin_change

        change_payload = {
            "setting_id": setting_id,
            "new_value": changed_fields,
            "old_value": old_fields,
        }

        change_req, auto_approved = create_governed_change(
            db, customer_id, corporate_admin_context.user_id,
            "EMAIL_SETTINGS_UPDATE", change_payload,
            apply_fn=_apply_admin_change,
        )

        if auto_approved:
            db.refresh(db_settings)
            return db_settings

        # Multi-admin: return 202
        from fastapi.responses import JSONResponse
        return JSONResponse(
            status_code=202,
            content={
                "message": "Email settings change submitted for approval by a second administrator. Credentials have been verified and updated.",
                "change_request_id": change_req.id,
                "status": "PENDING",
                "changed_fields": list(changed_fields.keys()),
            }
        )
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="UPDATE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.delete("/email-settings/{setting_id}", response_model=CustomerEmailSettingOut, dependencies=[Depends(check_for_read_only_mode)])
def delete_customer_email_settings(
    setting_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Corporate SMTP & IMAP email server settings")

    try:
        db_settings = crud_customer_email_setting.get(db, setting_id)
        if not db_settings or db_settings.customer_id != customer_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Email settings not found or do not belong to your customer.")

        # Dual-control governance for deleting email settings
        from app.core.governance import create_governed_change
        from app.api.v1.endpoints.issuance.base import _apply_admin_change

        change_payload = {
            "setting_id": setting_id,
            "sender_email": db_settings.sender_email,
        }

        change_req, auto_approved = create_governed_change(
            db, customer_id, corporate_admin_context.user_id,
            "EMAIL_SETTINGS_DELETE", change_payload,
            apply_fn=_apply_admin_change,
        )

        if auto_approved:
            db.refresh(db_settings)
            return db_settings

        # Multi-admin: return 202
        from fastapi.responses import JSONResponse
        return JSONResponse(
            status_code=202,
            content={
                "message": "Email settings deletion submitted for approval by a second administrator.",
                "change_request_id": change_req.id,
                "status": "PENDING",
            }
        )
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="SOFT_DELETE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.post("/email-settings/{setting_id}/restore", response_model=CustomerEmailSettingOut, dependencies=[Depends(check_for_read_only_mode)])
def restore_customer_email_settings(
    setting_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("email_setting:manage")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None
    customer_id = corporate_admin_context.customer_id
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, customer_id, "Corporate SMTP & IMAP email server settings")

    try:
        db_settings = db.query(CustomerEmailSetting).filter(
            CustomerEmailSetting.id == setting_id,
            CustomerEmailSetting.customer_id == customer_id,
            CustomerEmailSetting.is_deleted == True
        ).first()

        if not db_settings:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Email settings not found or not in a soft-deleted state, or do not belong to your customer."
            )
        
        restored_settings = crud_customer_email_setting.restore(db, db_settings, corporate_admin_context.user_id)
        return restored_settings
    except HTTPException as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=corporate_admin_context.user_id, action_type="RESTORE_FAILED", entity_type="CustomerEmailSetting", entity_id=setting_id, details={"customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


# --- NEW: Approval Request Management for Corporate Admin (Checker) ---
# All write operations must use check_for_read_only_mode

@router.get(
    "/approval-requests/",
    response_model=List[ApprovalRequestOut],
    dependencies=[Depends(check_approver_subscription_status)],
    summary="List approval requests for the Corporate Admin's customer"
)
def list_approval_requests(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_approver_context),
    status: Optional[ApprovalRequestStatusEnum] = Query(None, description="Filter by status (e.g., PENDING, APPROVED, REJECTED)"),
    action_type: Optional[str] = Query(None, description="Filter by action type (e.g., LG_RELEASE, LG_LIQUIDATE)"),
    skip: int = 0,
    limit: int = 100
):
    """
    Retrieves a list of approval requests for the authenticated Corporate Admin's customer.
    Allows filtering by status and action type. Eager-loads related LGRecord and User data.
    """
    customer_id = current_user.customer_id
    
    requests = crud_approval_request.get_all_for_customer(
        db,
        customer_id=customer_id,
        status_filter=status,
        action_type_filter=action_type,
        skip=skip,
        limit=limit,
        approver_id=current_user.user_id
    )
    
    return [ApprovalRequestOut.model_validate(req) for req in requests]

@router.get(
    "/approval-requests/{request_id}",
    response_model=ApprovalRequestOut,
    dependencies=[Depends(check_approver_subscription_status)],
    summary="Get details of a specific approval request"
)
def get_approval_request_details(
    request_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_approver_context)
):
    """
    Retrieves the details of a specific approval request, including the LG record snapshot
    and current LG record details for comparison.
    """
    customer_id = current_user.customer_id

    db_request = crud_approval_request.get_approval_request_by_id(db, request_id, customer_id)
    
    if not db_request:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Approval request not found or not accessible.")
    
    return ApprovalRequestOut.model_validate(db_request)


@router.post(
    "/approval-requests/{request_id}/approve",
    response_model=ApprovalRequestOut,
    dependencies=[Depends(check_approver_for_read_only_mode)],
    summary="Approve a pending approval request"
)
async def approve_approval_request(
    request_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_approver_context),
    request_info: Request = None
):
    """
    Allows a Corporate Admin (Checker) to approve a pending approval request.
    This executes the underlying action (Release, Liquidation, etc.) and invalidates other pending requests.
    """
    client_host = request_info.client.host if request_info else None
    customer_id = current_user.customer_id

    try:
        approved_request = await crud_approval_request.approve_request(
            db, 
            request_id=request_id,
            checker_user_id=current_user.user_id,
            customer_id=customer_id
        )
        
        log_action(
            db,
            user_id=current_user.user_id,
            action_type="APPROVAL_REQUEST_APPROVED",
            entity_type="ApprovalRequest",
            entity_id=approved_request.id,
            details={
                "lg_record_id": approved_request.entity_id if approved_request.entity_type == "LGRecord" else None,
                "action_type": approved_request.action_type,
                "status": approved_request.status.value,
                "checker_email": current_user.email,
            },
            customer_id=customer_id,
            lg_record_id=approved_request.entity_id if approved_request.entity_type == "LGRecord" else None,
        )
        
        return ApprovalRequestOut.model_validate(approved_request)
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="APPROVAL_REQUEST_APPROVED_FAILED", entity_type="ApprovalRequest", entity_id=request_id, details={"reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="APPROVAL_REQUEST_APPROVED_FAILED", entity_type="ApprovalRequest", entity_id=request_id, details={"reason": f"An unexpected error occurred: {e}"}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )


@router.post(
    "/approval-requests/{request_id}/reject",
    response_model=ApprovalRequestOut,
    dependencies=[Depends(check_approver_for_read_only_mode)],
    summary="Reject a pending approval request"
)
def reject_approval_request(
    request_id: int,
    reason: str = Body(..., embed=True, description="Reason for rejecting the approval request"),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_approver_context),
    request_info: Request = None
):
    """
    Allows a Corporate Admin (Checker) to reject a pending approval request.
    A reason for rejection is mandatory.
    """
    client_host = request_info.client.host if request_info else None
    customer_id = current_user.customer_id

    try:
        rejected_request = crud_approval_request.reject_request(
            db, 
            request_id=request_id,
            checker_user_id=current_user.user_id,
            customer_id=customer_id,
            reason=reason
        )
        
        log_action(
            db,
            user_id=current_user.user_id,
            action_type="APPROVAL_REQUEST_REJECTED",
            entity_type="ApprovalRequest",
            entity_id=rejected_request.id,
            details={
                "lg_record_id": rejected_request.entity_id if rejected_request.entity_type == "LGRecord" else None,
                "action_type": rejected_request.action_type,
                "status": rejected_request.status.value,
                "checker_email": current_user.email,
                "rejection_reason": reason,
            },
            customer_id=customer_id,
            lg_record_id=rejected_request.entity_id if rejected_request.entity_type == "LGRecord" else None,
        )
        return ApprovalRequestOut.model_validate(rejected_request)
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="APPROVAL_REQUEST_REJECTED_FAILED", entity_type="ApprovalRequest", entity_id=request_id, details={"reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="APPROVAL_REQUEST_REJECTED_FAILED", entity_type="ApprovalRequest", entity_id=request_id, details={"reason": f"An unexpected error occurred: {e}"}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )
@router.get("/audit-logs/", response_model=List[AuditLogOut], dependencies=[Depends(check_subscription_status)])
def read_corporate_admin_audit_logs(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("audit_log:view")),
    skip: int = 0,
    limit: int = 1000,
    user_id: Optional[int] = Query(None, description="Filter by user ID"),
    user_email: Optional[str] = Query(None, description="Filter by user email"),
    action_type: Optional[str] = Query(None, description="Filter by type of action (e.g., CREATE, UPDATE)"),
    entity_type: Optional[str] = Query(None, description="Filter by type of entity (e.g., User, CustomerEntity)"),
    entity_id: Optional[int] = Query(None, description="Filter by ID of the entity"),
    lg_record_id: Optional[int] = Query(None, description="Filter by ID of the LG Record (if applicable)"),
    start_date: Optional[str] = Query(None, description="Filter logs on or after this date"),
    end_date: Optional[str] = Query(None, description="Filter logs on or before this date"),
    search: Optional[str] = Query(None, description="Search term for action, entity, details, user email, or IP"),
):
    """
    Retrieves a list of audit log entries for the authenticated Corporate Admin's customer.
    Filters are applied on top of the customer scope. Includes user and entity names.
    """
    from app.crud.crud_audit import enrich_audit_logs

    customer_id = corporate_admin_context.customer_id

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
        lg_record_id=lg_record_id,
        start_date=start_date,
        end_date=end_date,
        search=search,
    )

    return enrich_audit_logs(db, raw_logs)


@router.get(
    "/audit-logs/export-csv",
    response_class=StreamingResponse,
    dependencies=[Depends(check_subscription_status)],
    summary="Export corporate admin audit logs to CSV"
)
def export_corporate_admin_audit_logs_to_csv(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(HasPermission("audit_log:view")),
    user_id: Optional[int] = Query(None, description="Filter by user ID"),
    user_email: Optional[str] = Query(None, description="Filter by user email"),
    action_type: Optional[str] = Query(None, description="Filter by type of action (e.g., CREATE, UPDATE)"),
    entity_type: Optional[str] = Query(None, description="Filter by type of entity (e.g., User, CustomerEntity)"),
    entity_id: Optional[int] = Query(None, description="Filter by ID of the entity"),
    lg_record_id: Optional[int] = Query(None, description="Filter by ID of the LG Record (if applicable)"),
    start_date: Optional[str] = Query(None, description="Filter logs on or after this date"),
    end_date: Optional[str] = Query(None, description="Filter logs on or before this date"),
    search: Optional[str] = Query(None, description="Search term for action, entity, details, user email, or IP"),
):
    """
    Exports a CSV file of audit log entries for the authenticated Corporate Admin's customer,
    applying the same filters as the main view.
    """
    from app.crud.crud_audit import enrich_audit_logs

    customer_id = corporate_admin_context.customer_id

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
        lg_record_id=lg_record_id,
        start_date=start_date,
        end_date=end_date,
        search=search,
    )

    enriched_logs = enrich_audit_logs(db, raw_logs)

    output = io.StringIO()
    writer = csv.writer(output)

    headers = ["Timestamp", "User Email", "User ID", "Action Type", "Entity Type", "Entity Name", "Entity ID", "LG Number", "Details", "IP Address"]
    writer.writerow(headers)

    for log in enriched_logs:
        writer.writerow([
            log.timestamp.isoformat() if log.timestamp else "",
            log.user_name or "System",
            log.user_id or "",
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
            "Content-Disposition": f"attachment; filename=corporate_audit_logs_{datetime.now().strftime('%Y-%m-%d')}.csv"
        }
    )

# --- NEW: Action Center Endpoints for Corporate Admin ---
# All read operations must use check_subscription_status
@router.get(
    "/action-center/lg-for-renewal",
    response_model=List[LGRecordOut],
    dependencies=[Depends(HasPermission("action_center:view")), Depends(check_subscription_status)],
    summary="Get LGs for renewal for the Corporate Admin's customer"
)
def get_action_center_lg_for_renewal(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    skip: int = 0,
    limit: int = 100
):
    """
    Retrieves LG records approaching expiry/renewal based on configured thresholds.
    """
    customer_id = corporate_admin_context.customer_id
    renewal_list = crud_lg_record.get_lg_records_for_renewal_reminder(db, customer_id)
    return renewal_list

@router.get(
    "/action-center/instructions/undelivered",
    response_model=List[LGInstructionOut],
    dependencies=[Depends(HasPermission("action_center:view")), Depends(check_subscription_status)],
    summary="Get undelivered instructions for the Corporate Admin's customer"
)
def get_action_center_instructions_undelivered(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    skip: int = 0,
    limit: int = 100
):
    customer_id = corporate_admin_context.customer_id
    
    # Safely retrieve configuration for the start days
    report_start_days_config = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.NUMBER_OF_DAYS_SINCE_ISSUANCE_TO_REPORT_UNDELIVERED
    )
    # Safely retrieve configuration for the stop days
    report_stop_days_config = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.NUMBER_OF_DAYS_SINCE_ISSUANCE_TO_STOP_REPORTING_UNDELIVERED
    )
    
    # Extract values with a default if the config is missing
    report_start_days = int(report_start_days_config.get('effective_value', 3)) if report_start_days_config else 3
    report_stop_days = int(report_stop_days_config.get('effective_value', 60)) if report_stop_days_config else 60

    if not (0 <= report_start_days < report_stop_days):
        logger.warning(f"Invalid report start/stop days config for customer {customer_id}. Using default range.")
        report_start_days = 3
        report_stop_days = 60
    
    instructions = crud_lg_instruction.get_undelivered_instructions_for_reporting(
        db, customer_id, report_start_days, report_stop_days
    )
    return instructions[skip:skip+limit]

@router.get(
    "/action-center/instructions/awaiting-reply",
    response_model=List[LGInstructionOut],
    dependencies=[Depends(HasPermission("action_center:view")), Depends(check_subscription_status)],
    summary="Get instructions awaiting a bank reply for the Corporate Admin's customer"
)
def get_action_center_instructions_awaiting_reply(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    skip: int = 0,
    limit: int = 100
):
    """
    Retrieves instructions that have been delivered but are awaiting a bank reply, based on configurable thresholds.
    """
    customer_id = corporate_admin_context.customer_id
    
    days_since_delivery = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.REMINDER_TO_BANKS_DAYS_SINCE_DELIVERY
    )['effective_value']
    
    days_since_issuance = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.REMINDER_TO_BANKS_DAYS_SINCE_ISSUANCE
    )['effective_value']
    
    max_days_since_issuance = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, GlobalConfigKey.REMINDER_TO_BANKS_MAX_DAYS_SINCE_ISSUANCE
    )['effective_value']

    awaiting_reply_instructions = crud_lg_instruction.get_instructions_for_bank_reminders(
        db, customer_id, int(days_since_delivery), int(days_since_issuance), int(max_days_since_issuance)
    )

    return awaiting_reply_instructions


@router.get(
    "/action-center/requests/pending-print",
    response_model=List[ApprovalRequestOut],
    dependencies=[Depends(HasPermission("action_center:view")), Depends(check_subscription_status)],
    summary="Get approved requests pending printing for the Corporate Admin's customer"
)
def get_approved_requests_pending_print(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    skip: int = 0,
    limit: int = 100
):
    """
    Retrieves approved approval requests that have generated a letter and are awaiting printing.
    """
    customer_id = corporate_admin_context.customer_id
    
    # Define which action types require printing (this is also defined in background tasks)
    INSTRUCTION_TYPES_REQUIRING_PRINTING = [
        "LG_RELEASE",
        "LG_LIQUIDATE",
        "LG_DECREASE_AMOUNT",
        "LG_AMENDMENT",
        "LG_ACTIVATE_NON_OPERATIVE",
        "LG_REMINDER_TO_BANKS",
        "LG_OWNER_CHANGE"
    ]
    
    pending_print_requests = crud_approval_request.get_all_for_customer(
        db,
        customer_id=customer_id,
        status_filter=ApprovalRequestStatusEnum.APPROVED,
        action_type_filter=INSTRUCTION_TYPES_REQUIRING_PRINTING
    )
    
    # Filter out requests that are already marked as printed in the instruction
    result = [
        req for req in pending_print_requests
        if req.related_instruction and not req.related_instruction.is_printed
    ]
    
    return result[skip:skip + limit]
# Assuming this code is in your end_user.py or corporate_admin.py file

# NOTE: You MUST ensure the _safe_generate_signed_url helper (and import asyncio)
# is defined at the top of this file, as provided in the previous step.

# @router.post("/system-notifications/{notification_id}/view", ...)
# This endpoint is already correct as it does not deal with image URLs.
@router.post(
    "/system-notifications/{notification_id}/view", 
    response_model=dict,
    dependencies=[Depends(check_for_read_only_mode)],
    summary="Logs an automatic view for a Corporate Admin system notification banner."
)
def log_corporate_admin_notification_view(
    notification_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    """
    Records a Corporate Admin's view of a system notification, incrementing the view count for display limits.
    """
    notification = crud_system_notification.get(db, id=notification_id)
    if not notification:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="System notification not found."
        )

    # Call the new CRUD method for display logging
    log = crud_system_notification.log_notification_display(
        db,
        user_id=corporate_admin_context.user_id,
        notification_id=notification_id
    )
    
    return {"status": "success", "view_count": log.view_count}

# --------------------------------------------------------------------------

@router.get(
    "/system-notifications/",
    response_model=List[SystemNotificationOut],
    dependencies=[Depends(check_subscription_status)],
    summary="Get active system notifications for the Corporate Admin's customer"
)
async def get_active_system_notifications_corporate_admin( # Use your existing function name
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    
    db.expire_all() 

    customer_id = corporate_admin_context.customer_id
    user_id = corporate_admin_context.user_id
    
    notifications = crud_system_notification.get_active_notifications_for_user(
        db, user_id=user_id, customer_id=customer_id
    )

    results = []
    for n in notifications:
        # CRITICAL FIX: Explicitly detach the ORM object from the session before mutation
        db.expunge(n)
        
        if n.image_url and n.image_url.startswith("gs://"):
            # Use the safe async wrapper
            import asyncio
            from app.core.ai_integration import generate_signed_gcs_url
            res_url = generate_signed_gcs_url(n.image_url)
            signed_url = await res_url if asyncio.iscoroutine(res_url) else res_url
            if signed_url:
                n.image_url = signed_url
        
        results.append(n)

    return results

# ==============================================================================
# QUOTATION MANAGEMENT
# ==============================================================================

from app.models.models_quotation import QuotationRequest, QuotationBankAssignment, QuotationBank, QuotationLeg
from app.schemas.schemas_quotation import QuotationRequestOut, QuotationLegOut, QuotationApprovalRequest, QuotationRescheduleRequest
from pydantic import BaseModel
from app.core.email_service import send_email, get_global_email_settings
from fastapi import BackgroundTasks
from app.services.quotation_release_scheduler import (
    broadcast_rfq_to_banks, schedule_rfq_bank_release, cancel_scheduled_rfq_release
)
import os
from app.schemas.all_schemas import BankOut
from app.crud.crud import crud_bank

@router.get("/banks", response_model=List[BankOut])
def get_system_banks(
    skip: int = 0,
    limit: int = 200,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Retrieves all standard system Banks."""
    return crud_bank.get_all(db, skip=skip, limit=limit)

@router.get("/quotations/pending-approvals", response_model=List[QuotationRequestOut])
def get_pending_quotation_approvals(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Lists all quotations awaiting internal corporate approval or scheduled for delayed release."""
    rfqs = db.query(QuotationRequest).options(
        selectinload(QuotationRequest.legs).selectinload(QuotationLeg.bank_configs),
        selectinload(QuotationRequest.assignments).selectinload(QuotationBankAssignment.quotation_bank).selectinload(QuotationBank.bank),
        joinedload(QuotationRequest.entity),
        joinedload(QuotationRequest.creator)
    ).filter(
        QuotationRequest.customer_id == corporate_admin_context.customer_id,
        QuotationRequest.status.in_(['PENDING_APPROVAL', 'APPROVED_SCHEDULED'])
    ).order_by(QuotationRequest.created_at.desc()).all()

    results = []
    for rfq in rfqs:
        rfq_dict = {c.name: getattr(rfq, c.name) for c in rfq.__table__.columns}
        rfq_dict['entity_name'] = rfq.entity.entity_name if rfq.entity else None
        
        creator_name = None
        if hasattr(rfq, 'creator') and rfq.creator:
            f_name = getattr(rfq.creator, 'first_name', '') or ''
            l_name = getattr(rfq.creator, 'last_name', '') or ''
            creator_name = f"{f_name} {l_name}".strip() or getattr(rfq.creator, 'email', None)
        elif hasattr(rfq, 'created_by') and rfq.created_by:
            creator_name = getattr(rfq.created_by, 'name', None) or getattr(rfq.created_by, 'email', None)
        rfq_dict['creator_name'] = creator_name

        banks_list = []
        for a in rfq.assignments:
            q_bank = a.quotation_bank
            b_name = q_bank.bank.name if (q_bank and q_bank.bank) else f"Bank #{a.quotation_bank_id}"
            assigned_vd = a.value_date or rfq.value_date
            assigned_vd_str = str(assigned_vd).split('T')[0] if assigned_vd else None
            assigned_alt = a.allow_alternative_value_date if a.allow_alternative_value_date is not None else bool(rfq.allow_alternative_value_date)
            assigned_base = a.quotation_base or rfq.quotation_base or "Execution"
            banks_list.append({
                "assignment_id": a.id,
                "bank_id": q_bank.bank_id if q_bank else 0,
                "bank_name": b_name,
                "quotation_base": assigned_base,
                "value_date": assigned_vd_str,
                "is_custom_value_date": bool(a.value_date and str(a.value_date).split('T')[0] != (str(rfq.value_date).split('T')[0] if rfq.value_date else '')),
                "allow_alternative_value_date": assigned_alt,
                "cost_min": a.cost_min or 0.0,
                "cost_percent": a.cost_percent or 0.0,
                "cost_max": a.cost_max or 0.0,
                "cost_flat": a.cost_flat or 0.0,
            })
        rfq_dict['assigned_banks'] = banks_list
        rfq_dict['legs'] = [QuotationLegOut.model_validate(leg) for leg in (rfq.legs or [])]
        results.append(QuotationRequestOut(**rfq_dict))
    return results

@router.post("/quotations/{rfq_id}/approve")
def approve_quotation(
    rfq_id: str,
    background_tasks: BackgroundTasks,
    payload: Optional[QuotationApprovalRequest] = None,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    request: Request = None
):
    """Approves a quotation and broadcasts it to assigned banks (or schedules delayed release)."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()
    
    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")
    
    if rfq.status not in ['PENDING_APPROVAL', 'NEEDS_REVISION']:
        raise HTTPException(status_code=400, detail=f"Quotation is in {rfq.status} status and cannot be approved.")

    from datetime import datetime, timezone
    now_utc = datetime.now(timezone.utc)
    rfq.admin_reviewed_at = now_utc

    from app.crud.base import log_action
    client_ip = request.client.host if request and request.client else None
    user_agent = request.headers.get("user-agent") if request else None

    # Check if a future scheduled release time was specified
    scheduled_time = payload.scheduled_release_at if payload else None
    if scheduled_time:
        if scheduled_time.tzinfo is None:
            scheduled_time = scheduled_time.replace(tzinfo=timezone.utc)
        else:
            scheduled_time = scheduled_time.astimezone(timezone.utc)

        if scheduled_time <= now_utc:
            scheduled_time = None  # Immediate if not in the future

    if scheduled_time:
        w_end = rfq.window_end
        if w_end and w_end.tzinfo is None:
            w_end = w_end.replace(tzinfo=timezone.utc)
        
        if w_end and scheduled_time >= w_end:
            raise HTTPException(
                status_code=400,
                detail=f"Scheduled release time must be earlier than the quotation window close time ({w_end.strftime('%Y-%m-%d %H:%M UTC')})."
            )

        rfq.status = 'APPROVED_SCHEDULED'
        rfq.scheduled_release_at = scheduled_time
        rfq.is_dispatched = False
        for leg in (rfq.legs or []):
            if leg.status == 'PENDING_APPROVAL':
                leg.status = 'APPROVED_SCHEDULED'
        from app.services.notifications import emit, EventCode
        emit(db, EventCode.RFQ_APPROVED, rfq, actor_user_id=corporate_admin_context.user_id)
        db.commit()

        job_id = schedule_rfq_bank_release(rfq_id=rfq.id, release_at=scheduled_time)
        rfq.scheduled_release_job_id = job_id
        db.commit()

        log_action(
            db,
            user_id=corporate_admin_context.user_id,
            action_type="QUOTATION_RFQ_APPROVED_SCHEDULED",
            entity_type="QuotationRequest",
            entity_id=None,
            details={
                "rfq_id": str(rfq.id),
                "ref_no": rfq.ref_no,
                "scheduled_release_at": scheduled_time.isoformat(),
                "approved_by_user_id": corporate_admin_context.user_id,
                "approved_by_email": corporate_admin_context.email,
                "client_ip": client_ip,
                "user_agent": user_agent
            },
            customer_id=corporate_admin_context.customer_id,
            ip_address=client_ip
        )
        db.commit()



        from app.services.quotation_approval_notifications import dispatch_rfq_approved_email
        dispatch_rfq_approved_email(
            db=db,
            background_tasks=background_tasks,
            rfq=rfq,
            admin_email=corporate_admin_context.email,
            scheduled_time=scheduled_time,
            request=request
        )

        return {
            "message": f"Quotation approved and scheduled for bank release at {scheduled_time.strftime('%Y-%m-%d %H:%M UTC')}.",
            "rfq_id": rfq.id,
            "status": rfq.status,
            "scheduled_release_at": rfq.scheduled_release_at
        }

    # Standard Immediate Release Flow
    rfq.status = 'PENDING'
    rfq.scheduled_release_at = None
    rfq.scheduled_release_job_id = None
    for leg in (rfq.legs or []):
        if leg.status in ('PENDING_APPROVAL', 'APPROVED_SCHEDULED'):
            leg.status = 'PENDING'
    from app.services.notifications import emit, EventCode
    emit(db, EventCode.RFQ_APPROVED, rfq, actor_user_id=corporate_admin_context.user_id)
    db.commit()

    log_action(
        db,
        user_id=corporate_admin_context.user_id,
        action_type="QUOTATION_RFQ_APPROVED",
        entity_type="QuotationRequest",
        entity_id=None,
        details={
            "rfq_id": str(rfq.id),
            "ref_no": rfq.ref_no,
            "type": rfq.type,
            "entity_id": rfq.entity_id,
            "entity_name": rfq.entity.entity_name if rfq.entity else None,
            "quotation_base": rfq.quotation_base,
            "legal_disclaimer_accepted": True,
            "approved_by_user_id": corporate_admin_context.user_id,
            "approved_by_email": corporate_admin_context.email,
            "approved_by_role": corporate_admin_context.role,
            "approved_at": now_utc.isoformat(),
            "client_ip": client_ip,
            "user_agent": user_agent
        },
        customer_id=corporate_admin_context.customer_id,
        ip_address=client_ip
    )
    db.commit()

    from app.services.quotation_approval_notifications import dispatch_rfq_approved_email
    dispatch_rfq_approved_email(
        db=db,
        background_tasks=background_tasks,
        rfq=rfq,
        admin_email=corporate_admin_context.email,
        scheduled_time=None,
        request=request
    )

    from app.core.routing import get_frontend_base_url
    base_url = get_frontend_base_url(request=request)
    background_tasks.add_task(broadcast_rfq_to_banks, rfq_id=rfq.id, base_url=base_url)

    from app.core.email_service import get_customer_email_settings
    email_settings_check, source_check = get_customer_email_settings(db, corporate_admin_context.customer_id, allow_platform_fallback=False)
    has_custom_smtp_check = bool(email_settings_check and source_check == "customer_specific")
    bank_dispatch_status = "DISPATCHED" if has_custom_smtp_check else "SUPPRESSED_NO_SMTP"
    email_notice = None if has_custom_smtp_check else (
        "Bank invitations were not sent via email because your organization does not have Custom SMTP configured. "
        "Please copy and distribute the secure links to your bank dealers manually, or configure your company email server in Settings."
    )

    approval_msg = (
        "Quotation approved and released to banks immediately."
        if has_custom_smtp_check
        else "Quotation approved and active. Note: Bank emails were not sent automatically because Custom SMTP is not configured."
    )

    return {
        "message": approval_msg,
        "rfq_id": rfq.id,
        "status": rfq.status,
        "bank_dispatch_status": bank_dispatch_status,
        "bank_email_dispatched": has_custom_smtp_check,
        "email_notice": email_notice
    }

@router.post("/quotations/{rfq_id}/broadcast")
def broadcast_quotation_to_banks(
    rfq_id: str,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    request: Request = None
):
    """Manually broadcasts or re-broadcasts RFQ invitation emails to all assigned banks."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()
    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")
    
    from app.core.routing import get_frontend_base_url
    base_url = get_frontend_base_url(request=request)
    background_tasks.add_task(broadcast_rfq_to_banks, rfq_id=rfq.id, base_url=base_url, force=True)
    return {"message": f"RFQ {rfq.ref_no} broadcast queued for all participating banks.", "rfq_id": rfq.id}

@router.post("/quotations/{rfq_id}/reschedule-release")
def reschedule_quotation_release(
    rfq_id: str,
    payload: QuotationRescheduleRequest,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    request: Request = None
):
    """Reschedules or immediately releases an RFQ currently waiting in APPROVED_SCHEDULED status."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")

    if rfq.status != 'APPROVED_SCHEDULED' or rfq.is_dispatched:
        raise HTTPException(status_code=400, detail="Only scheduled quotations awaiting dispatch can be rescheduled.")

    from datetime import datetime, timezone
    now_utc = datetime.now(timezone.utc)
    cancel_scheduled_rfq_release(rfq.id)

    # Option A: Release immediately
    if payload.release_now:
        rfq.status = 'PENDING'
        rfq.scheduled_release_at = None
        rfq.scheduled_release_job_id = None
        for leg in (rfq.legs or []):
            if leg.status in ('PENDING_APPROVAL', 'APPROVED_SCHEDULED'):
                leg.status = 'PENDING'
        db.commit()

        from app.core.routing import get_frontend_base_url
        base_url = get_frontend_base_url(request=request)
        background_tasks.add_task(broadcast_rfq_to_banks, rfq_id=rfq.id, base_url=base_url)

        return {"message": "Quotation released to banks immediately.", "rfq_id": rfq.id, "status": rfq.status}

    # Option B: Reschedule for a new time
    if not payload.scheduled_release_at:
        raise HTTPException(status_code=400, detail="New scheduled release time or release_now=true is required.")

    new_time = payload.scheduled_release_at
    if new_time.tzinfo is None:
        new_time = new_time.replace(tzinfo=timezone.utc)
    else:
        new_time = new_time.astimezone(timezone.utc)

    if new_time <= now_utc:
        raise HTTPException(status_code=400, detail="New scheduled release time must be in the future.")

    w_end = rfq.window_end
    if w_end and w_end.tzinfo is None:
        w_end = w_end.replace(tzinfo=timezone.utc)
    if w_end and new_time >= w_end:
        raise HTTPException(status_code=400, detail="New scheduled release time must be earlier than the quotation window close time.")

    job_id = schedule_rfq_bank_release(rfq_id=rfq.id, release_at=new_time)
    rfq.scheduled_release_at = new_time
    rfq.scheduled_release_job_id = job_id
    db.commit()

    return {
        "message": f"Bank release rescheduled for {new_time.strftime('%Y-%m-%d %H:%M UTC')}.",
        "rfq_id": rfq.id,
        "status": rfq.status,
        "scheduled_release_at": rfq.scheduled_release_at
    }

@router.post("/quotations/{rfq_id}/cancel-scheduled-release")
def cancel_scheduled_quotation_release(
    rfq_id: str,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Cancels a scheduled release and returns the RFQ to PENDING_APPROVAL status."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")

    if rfq.status != 'APPROVED_SCHEDULED' or rfq.is_dispatched:
        raise HTTPException(status_code=400, detail="Only scheduled quotations awaiting dispatch can be cancelled.")

    cancel_scheduled_rfq_release(rfq.id)

    rfq.status = 'PENDING_APPROVAL'
    rfq.scheduled_release_at = None
    rfq.scheduled_release_job_id = None
    db.commit()

    return {"message": "Scheduled release cancelled. RFQ returned to pending approval.", "rfq_id": rfq.id, "status": rfq.status}

@router.post("/quotations/{rfq_id}/reject")
def reject_quotation(
    rfq_id: str,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Rejects a quotation request."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()
    
    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")
    
    if rfq.status != 'PENDING_APPROVAL':
        raise HTTPException(status_code=400, detail=f"Quotation is in {rfq.status} status and cannot be rejected.")

    rfq.status = 'REJECTED'
    for leg in (rfq.legs or []):
        if leg.status not in ('REJECTED', 'CANCELLED'):
            leg.status = 'REJECTED'
    from app.services.notifications import emit, EventCode
    emit(db, EventCode.RFQ_REJECTED, rfq, actor_user_id=corporate_admin_context.user_id)
    db.commit()
    

    
    return {"message": "Quotation rejected.", "rfq_id": rfq.id}

class QuotationRevisionRequest(BaseModel):
    revision_notes: str

@router.post("/quotations/{rfq_id}/request-revision")
def request_quotation_revision(
    rfq_id: str,
    payload: QuotationRevisionRequest,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    request: Request = None
):
    """Returns a quotation to the maker for revision with administrator notes."""
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")

    if rfq.status != 'PENDING_APPROVAL':
        raise HTTPException(status_code=400, detail=f"Quotation is in {rfq.status} status and cannot be returned for revision.")

    notes = payload.revision_notes.strip() if payload.revision_notes else ""
    if not notes:
        raise HTTPException(status_code=400, detail="Please provide revision instructions for the maker.")

    rfq.status = 'NEEDS_REVISION'
    rfq.admin_revision_notes = notes
    rfq.admin_reviewed_at = func.now()
    from app.services.notifications import emit, EventCode
    emit(db, EventCode.RFQ_REVISION_REQUESTED, rfq, actor_user_id=corporate_admin_context.user_id)
    db.commit()



    # Dispatch Email to End User Maker
    from app.services.quotation_approval_notifications import dispatch_rfq_revision_requested_email
    dispatch_rfq_revision_requested_email(
        db=db,
        background_tasks=background_tasks,
        rfq=rfq,
        admin_notes=notes,
        admin_email=corporate_admin_context.email,
        request=request
    )

    return {"message": "Quotation returned to maker for revision.", "rfq_id": rfq.id, "status": "NEEDS_REVISION"}

class QuotationApprovalRequest(BaseModel):
    status: str

@router.patch("/quotations/{rfq_id}/approval", dependencies=[Depends(check_for_read_only_mode)])
def approve_quotation_request(
    rfq_id: str,
    approval_in: QuotationApprovalRequest,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
    request: Request = None
):
    """
    Allows a Corporate Admin to approve or reject an RFQ that is currently PENDING_APPROVAL.
    """
    if approval_in.status not in ["PENDING", "REJECTED"]:
        raise HTTPException(status_code=400, detail="Invalid approval status. Must be PENDING (for Approved) or REJECTED.")

    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation Request not found.")

    if rfq.status != "PENDING_APPROVAL":
        raise HTTPException(status_code=400, detail=f"Cannot approve/reject RFQ in {rfq.status} state.")

    rfq.status = approval_in.status
    from app.services.notifications import emit, EventCode
    emit(
        db,
        EventCode.RFQ_APPROVED if approval_in.status == "PENDING" else EventCode.RFQ_REJECTED,
        rfq,
        actor_user_id=corporate_admin_context.user_id,
    )
    db.commit()

    # Log the action
    log_action(
        db,
        user_id=corporate_admin_context.user_id,
        action_type=f"QUOTATION_{'APPROVED' if approval_in.status == 'PENDING' else 'REJECTED'}",
        entity_type="QuotationRequest",
        entity_id=None,
        details={"rfq_id": rfq.id, "ref_no": rfq.ref_no},
        customer_id=corporate_admin_context.customer_id
    )



    # Schedule or cancel 15-minute prior reminder
    try:
        from app.services.quotation_reminder_service import schedule_rfq_15m_reminder, cancel_rfq_15m_reminder
        if approval_in.status == "PENDING":
            schedule_rfq_15m_reminder(rfq_id=rfq.id, window_start=rfq.window_start, release_time=datetime.now(timezone.utc))
        else:
            cancel_rfq_15m_reminder(rfq_id=rfq.id)
    except Exception as rem_err:
        logger.warning(f"Failed to handle 15m reminder for RFQ {rfq.id}: {rem_err}")

    # Dispatch Emails if Approved
    if approval_in.status == "PENDING":
        email_settings, source = get_customer_email_settings_service(db, rfq.customer_id, allow_platform_fallback=False)
        if not email_settings or source != "customer_specific":
            logger.warning(
                f"Corporate Admin approve RFQ {rfq.id}: Customer {rfq.customer_id} has no valid custom SMTP configured. "
                "Bank email dispatch suppressed to protect platform domain from leaking."
            )
            assignments_to_email = []
        else:
            assignments_to_email = db.query(QuotationBankAssignment).filter(QuotationBankAssignment.rfq_id == rfq.id).all()

        from app.core.routing import get_frontend_base_url
        base_url = get_frontend_base_url(request=request)
        
        customer_branding = (rfq.entity.entity_name if rfq.entity else None) or (rfq.customer.name if rfq.customer else "Treasury Customer")
        for assignment in assignments_to_email:
            bank_row = db.query(QuotationBank).filter(QuotationBank.id == assignment.quotation_bank_id).first()
            if bank_row:
                if bank_row.bank and getattr(bank_row.bank, 'allow_manual_recording', False):
                    continue
                contacts = bank_row.contacts if isinstance(bank_row.contacts, list) and len(bank_row.contacts) > 0 else []
                if not contacts and bank_row.emails:
                    contacts = [{"email": e.strip(), "name": "", "role": "EXECUTION"} for e in bank_row.emails.split(',') if e.strip()]
                if not contacts:
                    continue

                all_bank_emails = list(dict.fromkeys(
                    c.get("email", "").strip() for c in contacts if c.get("email")
                ))
                approver_emails = list(dict.fromkeys(
                    c.get("email", "").strip() for c in contacts 
                    if c.get("role") == "APPROVER" and c.get("email")
                ))
                approver_set = {e.lower() for e in approver_emails}
                non_approver_emails = [e for e in all_bank_emails if e.lower() not in approver_set]

                has_approver = len(approver_emails) > 0
                has_execution = any(c.get("role") == "EXECUTION" for c in contacts)

                bank_display_name = bank_row.bank.name if bank_row.bank else "Bank Partner"
                from app.services.unified_email_builder import build_quotation_rfq_bank_email

                if assignment.approval_status == "PENDING" and has_approver and has_execution:
                    # Bank Approver authorization needed
                    for app_email in approver_emails:
                        approver_link = f"{base_url}/public-quotation/{assignment.token}?email={app_email}"
                        subject, body = build_quotation_rfq_bank_email(
                            rfq=rfq,
                            assignment=assignment,
                            bank_name=bank_display_name,
                            customer_branding=customer_branding,
                            link=approver_link,
                            email_purpose="BANK_APPROVAL_REQUIRED"
                        )
                        background_tasks.add_task(send_email, None, [app_email], subject, body, {}, email_settings, allow_platform_fallback=False)

                    if non_approver_emails:
                        subject, body = build_quotation_rfq_bank_email(
                            rfq=rfq,
                            assignment=assignment,
                            bank_name=bank_display_name,
                            customer_branding=customer_branding,
                            link="",
                            email_purpose="BANK_HEADS_UP"
                        )
                        background_tasks.add_task(send_email, None, non_approver_emails, subject, body, {}, email_settings, allow_platform_fallback=False)

                else:
                    # Standard Invitation - No bank approver required
                    link = f"{base_url}/public-quotation/{assignment.token}"
                    if all_bank_emails:
                        subject, body = build_quotation_rfq_bank_email(
                            rfq=rfq,
                            assignment=assignment,
                            bank_name=bank_display_name,
                            customer_branding=customer_branding,
                            link=link,
                            email_purpose="INVITATION"
                        )
                        background_tasks.add_task(
                            send_email,
                            None,
                            all_bank_emails,
                            subject,
                            body,
                            {}, 
                            email_settings,
                            allow_platform_fallback=False
                        )

    has_custom_smtp_patch = bool(approval_in.status == "PENDING" and email_settings and source == "customer_specific")
    bank_dispatch_status = "DISPATCHED" if has_custom_smtp_patch else ("SUPPRESSED_NO_SMTP" if approval_in.status == "PENDING" else "REJECTED")
    email_notice = None
    if approval_in.status == "PENDING" and not has_custom_smtp_patch:
        email_notice = (
            "Bank invitations were not sent via email because your organization does not have Custom SMTP configured. "
            "Please copy and distribute the secure links to your bank dealers manually, or configure your company email server in Settings."
        )

    return {
        "message": "Quotation status updated successfully.",
        "status": rfq.status,
        "bank_dispatch_status": bank_dispatch_status,
        "bank_email_dispatched": has_custom_smtp_patch,
        "email_notice": email_notice
    }


class QuotationCancellationRejectRequest(BaseModel):
    rejection_notes: Optional[str] = None


@router.get("/quotations/cancellation-requests", response_model=List[QuotationRequestOut])
def get_cancellation_requests(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Lists all quotations awaiting corporate admin approval for cancellation."""
    return db.query(QuotationRequest).filter(
        QuotationRequest.customer_id == corporate_admin_context.customer_id,
        QuotationRequest.status == 'CANCEL_REQUESTED'
    ).order_by(QuotationRequest.cancellation_requested_at.desc()).all()


@router.post("/quotations/{rfq_id}/approve-cancellation")
def approve_quotation_cancellation(
    rfq_id: str,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Approves an end-user cancellation request:
    - Sets RFQ status to CANCELLED.
    - Dispatches withdrawal notification emails to all invited banks (concealing internal reason).
    - Notifies the maker.
    - Audit logs the cancellation.
    """
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")

    if rfq.status != 'CANCEL_REQUESTED':
        raise HTTPException(status_code=400, detail=f"Quotation is in {rfq.status} status and has no pending cancellation request.")

    now = datetime.now(timezone.utc)
    rfq.status = 'CANCELLED'
    rfq.cancelled_at = now
    for leg in (rfq.legs or []):
        if leg.status not in ('CANCELLED',):
            leg.status = 'CANCELLED'
    from app.services.notifications import emit, EventCode
    emit(db, EventCode.RFQ_CANCELLATION_DECIDED, rfq,
         actor_user_id=corporate_admin_context.user_id, extra={"decision": "approved"})
    db.commit()

    # Cancel scheduled 15m reminder if registered
    try:
        from app.services.quotation_reminder_service import cancel_rfq_15m_reminder
        cancel_rfq_15m_reminder(rfq_id=rfq.id)
    except Exception as rem_err:
        logger.warning(f"Failed to cancel 15m reminder for RFQ {rfq.id}: {rem_err}")

    # Dispatch withdrawal emails to all assigned banks
    assignments = db.query(QuotationBankAssignment).filter(QuotationBankAssignment.rfq_id == rfq.id).all()
    email_settings, source = get_customer_email_settings_service(db, rfq.customer_id, allow_platform_fallback=False)
    customer_branding = rfq.customer.name if rfq.customer else "Corporate Treasury"

    if email_settings and source == "customer_specific":
        from app.services.unified_email_builder import build_quotation_withdrawn_bank_email
        for assignment in assignments:
            # If bank already declined participation or expired, do not send cancellation emails
            if assignment.approval_status in ('DECLINED', 'EXPIRED'):
                continue

            bank_row = db.query(QuotationBank).filter(QuotationBank.id == assignment.quotation_bank_id).first()
            if not bank_row:
                continue
            if bank_row.bank and getattr(bank_row.bank, 'allow_manual_recording', False):
                continue

            # Extract structured contacts with roles
            if bank_row.contacts and isinstance(bank_row.contacts, list) and len(bank_row.contacts) > 0:
                contacts = bank_row.contacts
            else:
                emails_list = [e.strip() for e in (bank_row.emails or "").split(",") if e.strip()]
                contacts = [{"email": e, "name": "", "role": "EXECUTION"} for e in emails_list]

            all_emails = [c.get("email", "").strip() for c in contacts if c.get("email")]

            # All contacts received the original RFQ notification (approvers got the approval request,
            # execution/viewers got a heads-up), so all should be notified of cancellation.
            target_emails = all_emails

            if target_emails:
                bank_display_name = bank_row.bank.name if bank_row.bank else "Bank Partner"
                from app.services.unified_email_builder import build_quotation_rfq_bank_email
                subject, body = build_quotation_withdrawn_bank_email(
                    rfq=rfq,
                    bank_name=bank_display_name,
                    customer_branding=customer_branding
                )
                background_tasks.add_task(
                    send_email,
                    None,
                    target_emails,
                    subject,
                    body,
                    {},
                    email_settings,
                    allow_platform_fallback=False
                )



    from app.crud.crud import log_action
    log_action(
        db=db,
        user_id=corporate_admin_context.user_id,
        action_type="QUOTATION_CANCELLATION_APPROVED",
        entity_type="QuotationRequest",
        entity_id=None,
        details={
            "rfq_id": rfq.id,
            "ref_no": rfq.ref_no,
            "message": f"Corporate admin approved cancellation of RFQ {rfq.ref_no}. Counterparties notified."
        },
        customer_id=corporate_admin_context.customer_id
    )

    return {"message": "Quotation cancellation approved and counterparties notified.", "rfq_id": rfq.id, "status": "CANCELLED"}


@router.post("/quotations/{rfq_id}/reject-cancellation")
def reject_quotation_cancellation(
    rfq_id: str,
    payload: QuotationCancellationRejectRequest = None,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Rejects a cancellation request, restoring the RFQ status back to PENDING.
    """
    rfq = db.query(QuotationRequest).filter(
        QuotationRequest.id == rfq_id,
        QuotationRequest.customer_id == corporate_admin_context.customer_id
    ).first()

    if not rfq:
        raise HTTPException(status_code=404, detail="Quotation not found.")

    if rfq.status != 'CANCEL_REQUESTED':
        raise HTTPException(status_code=400, detail=f"Quotation is in {rfq.status} status and has no pending cancellation request.")

    rfq.status = 'PENDING'
    from app.services.notifications import emit, EventCode
    emit(db, EventCode.RFQ_CANCELLATION_DECIDED, rfq,
         actor_user_id=corporate_admin_context.user_id, extra={"decision": "declined"})
    db.commit()

    # Notify maker
    rejection_notes = payload.rejection_notes if payload and payload.rejection_notes else "No specific notes provided."


    from app.crud.crud import log_action
    log_action(
        db=db,
        user_id=corporate_admin_context.user_id,
        action_type="QUOTATION_CANCELLATION_REJECTED",
        entity_type="QuotationRequest",
        entity_id=None,
        details={
            "rfq_id": rfq.id,
            "ref_no": rfq.ref_no,
            "notes": rejection_notes,
            "message": f"Corporate admin rejected cancellation of RFQ {rfq.ref_no}."
        },
        customer_id=corporate_admin_context.customer_id
    )

    return {"message": "Quotation cancellation request rejected. RFQ restored to active schedule.", "rfq_id": rfq.id, "status": "PENDING"}


@router.post("/quotations/{rfq_id}/accept-deal")
async def accept_quotation_deal(
    rfq_id: str,
    request: Request = None,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Corporate Admin manually confirms acceptance of the winning quotation deal.
    Finalizes the status, commits the trade execution, and dispatches confirmation/regret emails.
    Optionally accepts a list of specific accepted_leg_ids and declined_leg_ids for multi-leg RFQs.
    """
    from app.services.deal_acceptance_service import execute_shared_deal_acceptance
    body = {}
    if request:
        try:
            body = await request.json()
        except Exception:
            body = {}

    return await execute_shared_deal_acceptance(
        rfq_id=rfq_id,
        user_id=corporate_admin_context.user_id,
        accepted_leg_ids=body.get("accepted_leg_ids"),
        declined_leg_ids=body.get("declined_leg_ids"),
        db=db
    )


@router.post("/quotations/{rfq_id}/decline-deal")
async def decline_quotation_deal(
    rfq_id: str,
    request: Request = None,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Corporate Admin manually declines/rejects the deal outcome.
    Marks RFQ as rejected and records reason.
    """
    from app.services.deal_acceptance_service import execute_shared_deal_decline
    body = {}
    if request:
        try:
            body = await request.json()
        except Exception:
            body = {}
    reason = body.get("reason", "Declined by corporate treasury desk")
    update_reason_only = bool(body.get("update_reason_only", False))

    return await execute_shared_deal_decline(
        rfq_id=rfq_id,
        user_id=corporate_admin_context.user_id,
        reason=reason,
        db=db,
        update_reason_only=update_reason_only
    )


@router.get("/quotations/active-acceptance-alert")
def get_active_acceptance_alert_corporate_admin(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Polls for active RFQ deals currently awaiting binding corporate acceptance
    for the authenticated corporate admin.
    """
    from app.services.deal_acceptance_service import get_active_deal_awaiting_acceptance
    user_role = corporate_admin_context.role.value if hasattr(corporate_admin_context.role, 'value') else str(corporate_admin_context.role)
    return get_active_deal_awaiting_acceptance(
        user_id=corporate_admin_context.user_id,
        customer_id=corporate_admin_context.customer_id,
        user_role=user_role,
        db=db
    )



# ==============================================================================
# ORGANIZATION & TEAMS (Departments & Approval Groups)
# ==============================================================================

@router.get("/departments/", response_model=List[DepartmentOut], dependencies=[Depends(require_issuance_module), Depends(check_subscription_status)])
def list_departments(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    depts = crud_department.get_all_for_customer(db, corporate_admin_context.customer_id)
    for d in depts:
        if d.manager:
            d.manager_email = d.manager.email
    return depts

@router.post("/departments/", response_model=DepartmentOut, dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def create_department(
    dept_in: DepartmentCreate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Department structure")

    from app.core.governance import create_governed_change
    from app.api.v1.endpoints.issuance.base import _apply_admin_change
    change_req, auto_approved = create_governed_change(
        db, corporate_admin_context.customer_id, corporate_admin_context.user_id,
        "DEPARTMENT_CREATE", {"new_value": dept_in.model_dump()},
        apply_fn=_apply_admin_change,
    )
    if auto_approved:
        # Already created by _apply_admin_change — fetch the latest dept
        from app.models.models import Department
        dept = db.query(Department).filter(
            Department.customer_id == corporate_admin_context.customer_id,
            Department.name == dept_in.name,
            Department.is_deleted == False
        ).order_by(Department.id.desc()).first()
        if dept and dept.manager:
            dept.manager_email = dept.manager.email
        return dept
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=202, content={
        "message": "Department creation submitted for approval.",
        "change_request_id": change_req.id, "status": "PENDING"
    })

@router.put("/departments/{dept_id}", response_model=DepartmentOut, dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def update_department(
    dept_id: int,
    dept_in: DepartmentUpdate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Department structure")

    db_dept = crud_department.get(db, id=dept_id)
    if not db_dept or db_dept.customer_id != corporate_admin_context.customer_id:
        raise HTTPException(status_code=404, detail="Department not found.")

    from app.core.governance import create_governed_change
    from app.api.v1.endpoints.issuance.base import _apply_admin_change
    change_req, auto_approved = create_governed_change(
        db, corporate_admin_context.customer_id, corporate_admin_context.user_id,
        "DEPARTMENT_UPDATE", {"entity_id": dept_id, "new_value": dept_in.model_dump(exclude_unset=True)},
        apply_fn=_apply_admin_change,
    )
    if auto_approved:
        db.refresh(db_dept)
        if db_dept.manager:
            db_dept.manager_email = db_dept.manager.email
        return db_dept
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=202, content={
        "message": "Department update submitted for approval.",
        "change_request_id": change_req.id, "status": "PENDING"
    })

@router.delete("/departments/{dept_id}", dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def delete_department(
    dept_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Department structure")

    db_dept = crud_department.get(db, id=dept_id)
    if not db_dept or db_dept.customer_id != corporate_admin_context.customer_id:
        raise HTTPException(status_code=404, detail="Department not found.")
    
    dept_name = db_dept.name

    # --- CASCADE: Remove any DEPT_MATCH workflow policies for this department ---
    from app.models.models_issuance import IssuanceWorkflowPolicy
    orphaned_policies = db.query(IssuanceWorkflowPolicy).filter(
        IssuanceWorkflowPolicy.customer_id == corporate_admin_context.customer_id,
        IssuanceWorkflowPolicy.condition_type == "DEPT_MATCH",
        func.lower(IssuanceWorkflowPolicy.condition_value) == dept_name.lower()
    ).all()
    
    removed_count = len(orphaned_policies)
    for policy in orphaned_policies:
        db.delete(policy)
    
    crud_department.soft_delete(db, db_dept)
    log_action(db, user_id=corporate_admin_context.user_id, action_type="DELETE", entity_type="Department", entity_id=dept_id, details={"name": dept_name}, customer_id=corporate_admin_context.customer_id)

    # Audit log the cascade
    if removed_count > 0:
        log_action(
            db, user_id=corporate_admin_context.user_id,
            action_type="DEPT_APPROVAL_POLICIES_CASCADED",
            entity_type="Department",
            entity_id=dept_id,
            details={
                "department_name": dept_name,
                "policies_removed": removed_count
            },
            customer_id=corporate_admin_context.customer_id
        )

    return {
        "message": "Department deleted successfully.",
        "cascaded_policies_removed": removed_count
    }

@router.get("/approval-groups/", response_model=List[ApprovalGroupOut], dependencies=[Depends(require_issuance_module), Depends(check_subscription_status)])
def list_approval_groups(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    return crud_approval_group.get_all_for_customer(db, corporate_admin_context.customer_id)

@router.post("/approval-groups/", response_model=ApprovalGroupOut, dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def create_approval_group(
    group_in: ApprovalGroupCreate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Approval group setup")

    from app.core.governance import create_governed_change
    from app.api.v1.endpoints.issuance.base import _apply_admin_change
    change_req, auto_approved = create_governed_change(
        db, corporate_admin_context.customer_id, corporate_admin_context.user_id,
        "GROUP_CREATE", {"new_value": group_in.model_dump()},
        apply_fn=_apply_admin_change,
    )
    if auto_approved:
        from app.models.models import ApprovalGroup
        grp = db.query(ApprovalGroup).filter(
            ApprovalGroup.customer_id == corporate_admin_context.customer_id,
            ApprovalGroup.name == group_in.name,
            ApprovalGroup.is_deleted == False
        ).order_by(ApprovalGroup.id.desc()).first()
        return grp
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=202, content={
        "message": "Approval group creation submitted for approval.",
        "change_request_id": change_req.id, "status": "PENDING"
    })

@router.put("/approval-groups/{group_id}", response_model=ApprovalGroupOut, dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def update_approval_group(
    group_id: int,
    group_in: ApprovalGroupUpdate,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Approval group setup")

    db_group = crud_approval_group.get(db, id=group_id)
    if not db_group or db_group.customer_id != corporate_admin_context.customer_id:
        raise HTTPException(status_code=404, detail="Group not found.")

    from app.core.governance import create_governed_change
    from app.api.v1.endpoints.issuance.base import _apply_admin_change
    change_req, auto_approved = create_governed_change(
        db, corporate_admin_context.customer_id, corporate_admin_context.user_id,
        "GROUP_UPDATE", {"entity_id": group_id, "new_value": group_in.model_dump(exclude_unset=True)},
        apply_fn=_apply_admin_change,
    )
    if auto_approved:
        db.refresh(db_group)
        return db_group
    from fastapi.responses import JSONResponse
    return JSONResponse(status_code=202, content={
        "message": "Approval group update submitted for approval.",
        "change_request_id": change_req.id, "status": "PENDING"
    })

@router.delete("/approval-groups/{group_id}", dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def delete_approval_group(
    group_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Approval group setup")

    db_group = crud_approval_group.get(db, id=group_id)
    if not db_group or db_group.customer_id != corporate_admin_context.customer_id:
        raise HTTPException(status_code=404, detail="Group not found.")
    group_name = db_group.name
    crud_approval_group.soft_delete(db, db_group)
    log_action(db, user_id=corporate_admin_context.user_id, action_type="DELETE", entity_type="ApprovalGroup", entity_id=group_id, details={"name": group_name}, customer_id=corporate_admin_context.customer_id)
    return {"message": "Group deleted successfully."}

# ==============================================================================
# RECONCILIATION SUPPORT (Currencies)
# ==============================================================================

@router.get("/currencies", response_model=List[CurrencyOut])
def list_currencies_for_reconciliation(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """
    Returns the list of all active currencies for reconciliation purposes.
    """
    return crud_currency.get_all(db)


# ==============================================================================
# --- Corporate Projects (for facility dedication) ---
# ==============================================================================
from app.models.models_issuance import CorporateProject

@router.get("/projects/", dependencies=[Depends(require_issuance_module), Depends(check_subscription_status)])
def list_projects(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """List all projects for this customer."""
    return db.query(CorporateProject).filter(
        CorporateProject.customer_id == corporate_admin_context.customer_id
    ).order_by(CorporateProject.name).all()

@router.post("/projects/", status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def create_project(
    project_data: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Create a new project."""
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Corporate project directory")

    project = CorporateProject(
        customer_id=corporate_admin_context.customer_id,
        name=project_data["name"],
        project_type=project_data.get("project_type", "PROJECT"),
        reference_number=project_data.get("reference_number"),
        status=project_data.get("status", "ACTIVE"),
    )
    db.add(project)
    db.commit()
    db.refresh(project)
    return project

@router.put("/projects/{project_id}", dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def update_project(
    project_id: int,
    project_data: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Update a project."""
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Corporate project directory")

    project = db.query(CorporateProject).filter(
        CorporateProject.id == project_id,
        CorporateProject.customer_id == corporate_admin_context.customer_id
    ).first()
    if not project:
        raise HTTPException(status_code=404, detail="Project not found")
    for key in ["name", "project_type", "reference_number", "status"]:
        if key in project_data:
            setattr(project, key, project_data[key])
    db.commit()
    db.refresh(project)
    return project

@router.delete("/projects/{project_id}", dependencies=[Depends(require_issuance_module), Depends(check_for_read_only_mode)])
def delete_project(
    project_id: int,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Delete a project."""
    from app.core.trial_guard import enforce_trial_setup_preview
    enforce_trial_setup_preview(db, corporate_admin_context.customer_id, "Corporate project directory")

    project = db.query(CorporateProject).filter(
        CorporateProject.id == project_id,
        CorporateProject.customer_id == corporate_admin_context.customer_id
    ).first()
    if not project:
        raise HTTPException(status_code=404, detail="Project not found")
    db.delete(project)
    db.commit()
    return {"ok": True}

@router.get("/cbe-rates-history")
def get_cbe_rates_history(
    limit: int = 30,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Returns the historical audit trail of Central Bank of Egypt (CBE) policy benchmark rates."""
    from app.models.models import CBEInterestRateHistory
    records = db.query(CBEInterestRateHistory).order_by(
        CBEInterestRateHistory.rate_date.desc()
    ).limit(limit).all()

    return [
        {
            "id": r.id,
            "rate_date": r.rate_date.isoformat() if r.rate_date else None,
            "lending_rate": r.lending_rate,
            "deposit_rate": r.deposit_rate,
            "mid_corridor_rate": r.mid_corridor_rate,
            "source": r.source,
            "recorded_at": r.created_at.isoformat() if r.created_at else None
        }
        for r in records
    ]

@router.post("/cbe-rates-sync")
async def trigger_cbe_rates_sync(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context)
):
    """Manually triggers an immediate synchronization of official Central Bank of Egypt policy rates."""
    from app.core.background_tasks import run_daily_cbe_lending_rate_sync
    from app.models.models import CBEInterestRateHistory
    
    await run_daily_cbe_lending_rate_sync(db)
    
    latest = db.query(CBEInterestRateHistory).order_by(
        CBEInterestRateHistory.rate_date.desc()
    ).first()
    
    return {
        "success": True,
        "message": "CBE policy interest rates synchronized successfully.",
        "latest_rate": {
            "rate_date": latest.rate_date.isoformat() if latest and latest.rate_date else None,
            "lending_rate": latest.lending_rate if latest else 21.0,
            "deposit_rate": latest.deposit_rate if latest else 20.0,
            "mid_corridor_rate": latest.mid_corridor_rate if latest else 20.5,
            "source": latest.source if latest else "CBE_PORTAL_SYNC"
        }
    }


# ==============================================================================
# Weekly Automated Executive Bulletin (Opt-In, Live Preview, Send-Test, AI Log)
# ==============================================================================

class WeeklyBulletinPreferencesIn(BaseModel):
    is_subscribed: bool = True
    delivery_day: str = "sun"
    preferred_language: str = "en"
    include_fx_summary: bool = True
    include_market_news: bool = True
    include_ai_insights: bool = True


def _get_or_create_bulletin_subscription(db: Session, user_id: int, customer_id: int):
    from app.models.models_bulletin import WeeklyBulletinSubscription
    sub = (
        db.query(WeeklyBulletinSubscription)
        .filter(WeeklyBulletinSubscription.user_id == user_id)
        .first()
    )
    if not sub:
        sub = WeeklyBulletinSubscription(
            user_id=user_id,
            customer_id=customer_id,
            is_subscribed=False,
        )
        db.add(sub)
        db.commit()
        db.refresh(sub)
    return sub


@router.get("/weekly-bulletin/subscription", dependencies=[Depends(check_subscription_status)])
def get_weekly_bulletin_subscription(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    sub = _get_or_create_bulletin_subscription(
        db, corporate_admin_context.user_id, corporate_admin_context.customer_id
    )
    return {
        "id": sub.id,
        "is_subscribed": sub.is_subscribed,
        "delivery_day": sub.delivery_day,
        "preferred_language": sub.preferred_language,
        "include_fx_summary": sub.include_fx_summary,
        "include_market_news": sub.include_market_news,
        "include_ai_insights": sub.include_ai_insights,
        "section_weights": sub.section_weights,
        "issue_count": sub.issue_count,
        "last_sent_at": sub.last_sent_at.isoformat() if sub.last_sent_at else None,
    }


@router.put("/weekly-bulletin/subscription", dependencies=[Depends(check_subscription_status)])
def update_weekly_bulletin_subscription(
    payload: WeeklyBulletinPreferencesIn,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    sub = _get_or_create_bulletin_subscription(
        db, corporate_admin_context.user_id, corporate_admin_context.customer_id
    )
    sub.is_subscribed = payload.is_subscribed
    sub.delivery_day = payload.delivery_day
    sub.preferred_language = payload.preferred_language
    sub.include_fx_summary = payload.include_fx_summary
    sub.include_market_news = payload.include_market_news
    sub.include_ai_insights = payload.include_ai_insights
    db.commit()
    db.refresh(sub)
    return {"success": True, "is_subscribed": sub.is_subscribed}


@router.get("/weekly-bulletin/preview", dependencies=[Depends(check_subscription_status)])
async def preview_weekly_bulletin(
    refresh_news: bool = True,
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    """Generates a live preview (HTML + structured data + AI evolution suggestions) without sending email."""
    from app.services.weekly_bulletin_service import (
        sync_free_market_news,
        collect_weekly_bulletin_data,
        generate_ai_bulletin_narrative,
        render_weekly_bulletin_html,
    )

    if refresh_news:
        await sync_free_market_news(db)

    sub = _get_or_create_bulletin_subscription(
        db, corporate_admin_context.user_id, corporate_admin_context.customer_id
    )
    data = collect_weekly_bulletin_data(db, corporate_admin_context.customer_id, subscription=sub)
    lang = (sub.preferred_language or "en").lower()
    narrative = await generate_ai_bulletin_narrative(data, include_ai=sub.include_ai_insights, language=lang)
    html, theme_key = render_weekly_bulletin_html(data=data, narrative=narrative, subscription_id=sub.id, language=lang)
    return {
        "issue_number": data["issue_number"],
        "theme_key": theme_key,
        "data": data,
        "narrative": narrative,
        "ai_evolution_suggestions": narrative.get("evolution_suggestions", []),
        "html": html,
    }


@router.post("/weekly-bulletin/send-test", dependencies=[Depends(check_subscription_status)])
async def send_test_weekly_bulletin(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    """Builds and sends the Weekly Executive Bulletin immediately to the logged-in Corporate Admin."""
    from app.services.weekly_bulletin_service import (
        sync_free_market_news,
        build_and_send_bulletin_for_subscription,
    )

    await sync_free_market_news(db)
    sub = _get_or_create_bulletin_subscription(
        db, corporate_admin_context.user_id, corporate_admin_context.customer_id
    )
    result = await build_and_send_bulletin_for_subscription(db, sub, send_now=True)
    return {
        "success": result["sent"],
        "send_error": result["send_error"],
        "snapshot_id": result["snapshot_id"],
        "issue_number": result["issue_number"],
        "theme_key": result["theme_key"],
        "ai_evolution_suggestions": result["narrative"].get("evolution_suggestions", []),
    }


@router.get("/weekly-bulletin/evolution-log", dependencies=[Depends(check_subscription_status)])
def get_weekly_bulletin_evolution_log(
    db: Session = Depends(get_db),
    corporate_admin_context: TokenData = Depends(get_current_corporate_admin_context),
):
    """Returns historical snapshots, feedback stats, and AI Gap-Advisor evolution suggestions."""
    from app.models.models_bulletin import WeeklyBulletinSnapshot

    snaps = (
        db.query(WeeklyBulletinSnapshot)
        .filter(WeeklyBulletinSnapshot.customer_id == corporate_admin_context.customer_id)
        .order_by(WeeklyBulletinSnapshot.issue_number.desc())
        .limit(12)
        .all()
    )
    return [
        {
            "id": s.id,
            "issue_number": s.issue_number,
            "week_start": s.week_start.isoformat(),
            "week_end": s.week_end.isoformat(),
            "theme_key": s.theme_key,
            "spotlight_key": s.spotlight_key,
            "ai_evolution_notes": s.ai_evolution_notes,
            "feedback_stats": s.feedback_stats,
        }
        for s in snaps
    ]
