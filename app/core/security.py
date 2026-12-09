# app/core/security.py
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any

from fastapi import Depends, HTTPException, status, Request, Response
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy.orm import Session

from app.constants import UserRole, SubscriptionStatus
from app.database import get_db
from app.crud.crud import crud_user, crud_role_permission

# --- Configuration & Environment Variables ---

SECRET_KEY = os.getenv("SECRET_KEY")
ALGORITHM = os.getenv("ALGORITHM", "HS256")
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("ACCESS_TOKEN_EXPIRE_MINUTES", 25))
TRUST_X_FORWARDED = os.getenv(
    "TRUST_X_FORWARDED",
    "true" if os.getenv("RENDER") else "false",
).lower() == "true"

if SECRET_KEY is None:
    raise ValueError("SECRET_KEY environment variable is not set.")

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="api/v2/login", auto_error=False)

# Short-TTL in-memory cache for role -> permission names so get_current_user
# does not hit the DB on every authenticated API request.
_ROLE_PERM_CACHE: Dict[str, tuple[float, List[str]]] = {}
_ROLE_PERM_CACHE_LOCK = threading.Lock()
_ROLE_PERM_CACHE_TTL_SECONDS = 60.0


def invalidate_role_permissions_cache(role: Optional[str] = None) -> None:
    """Clears cached permissions for a specific role or all roles."""
    with _ROLE_PERM_CACHE_LOCK:
        if role is None:
            _ROLE_PERM_CACHE.clear()
        else:
            _ROLE_PERM_CACHE.pop(role, None)


def _get_cached_role_permissions(db: Session, role: str) -> List[str]:
    now = time.monotonic()
    with _ROLE_PERM_CACHE_LOCK:
        entry = _ROLE_PERM_CACHE.get(role)
        if entry is not None and (now - entry[0]) < _ROLE_PERM_CACHE_TTL_SECONDS:
            return entry[1]

    db_permissions = crud_role_permission.get_permissions_for_role(db, role)
    permission_names = [p.name for p in db_permissions]
    with _ROLE_PERM_CACHE_LOCK:
        _ROLE_PERM_CACHE[role] = (time.monotonic(), permission_names)
    return permission_names


# --- Data Models ---

class TokenData(BaseModel):
    email: Optional[EmailStr] = None
    user_id: Optional[int] = None
    role: Optional[UserRole] = None
    permissions: List[str] = Field([], description="List of permission names associated with the user's role.")
    customer_id: Optional[int] = Field(None, description="Include customer_id in token data")
    has_all_entity_access: Optional[bool] = Field(True, description="True if user has access to all entities, False if restricted")
    entity_ids: List[int] = Field([], description="List of customer entity IDs this user has access to.")
    must_change_password: Optional[bool] = Field(False, description="True if user must change password on next login.")
    subscription_status: Optional[SubscriptionStatus] = Field(None, description="Current subscription status of the customer.")
    must_accept_policies: Optional[bool] = Field(False, description="True if user needs to accept legal policies.")
    last_accepted_legal_version: Optional[float] = Field(None, description="Version of legal artifacts last accepted.")
    is_mfa_verified: bool = Field(True, description="False if the user still needs to enter an email code.")
    has_custody_module: bool = Field(True, description="True if the customer's subscription includes LG Custody.")
    has_issuance_module: bool = Field(False, description="True if the customer's subscription includes LG Issuance.")
    has_quotation_module: bool = Field(False, description="True if the customer's subscription includes Quotations.")
    has_reconciliation_module: bool = Field(False, description="True if the customer's subscription includes Bank Reconciliation.")
    can_email_inbox: bool = Field(True, description="True if the customer's subscription includes Smart Inbox.")
    customer_name: Optional[str] = Field(None, description="Customer organization name")
    subscription_end_date: Optional[str] = Field(None, description="Subscription expiration date in ISO format")

# --- Core Functions ---

def create_access_token(data: Dict[str, Any], expires_delta: Optional[timedelta] = None) -> str:
    """Creates a JWT access token with an expiration time."""
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.now(timezone.utc) + expires_delta
    else:
        expire = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt


def get_client_ip(request: Request) -> str:
    if TRUST_X_FORWARDED:
        # 1. Check for X-Forwarded-For when behind a trusted reverse proxy (e.g. Render)
        x_forwarded_for = request.headers.get("x-forwarded-for")
        if x_forwarded_for:
            return x_forwarded_for.split(',')[0].strip()

        # 2. Check for X-Real-IP (used by some trusted proxies)
        x_real_ip = request.headers.get("x-real-ip")
        if x_real_ip:
            return x_real_ip.strip()

    # 3. Direct connection host (cannot be spoofed via HTTP headers)
    if request.client and request.client.host:
        return request.client.host

    return "IP_NOT_FOUND"

def verify_access_token(token: str) -> Dict[str, Any]:
    """Decodes and validates a full JWT access token, rejecting pre-MFA challenge tokens."""
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid or expired access token: {e}",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if payload.get("token_use") == "mfa_challenge" or payload.get("is_mfa_verified") is False:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="MFA verification is required before using this session.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return payload

# --- Dependencies ---


def get_current_user(
    request: Request,
    response: Response,
    token: Optional[str] = Depends(oauth2_scheme),
    db: Session = Depends(get_db)
) -> TokenData:
    """
    Validates the JWT token, checks DB for user existence/active status, 
    and loads permissions. Supports token via Header or Query Param.
    """
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )

    # 1. Extract Token (Header preference, fallback to Query Param)
    if token is None:
        token = request.query_params.get("token")
        if token is None:
            raise credentials_exception

    # 2. Decode and Parse Token
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        
        email: str = payload.get("sub")
        user_id: int = payload.get("user_id")
        role: str = payload.get("role")
        
        if email is None or user_id is None or role is None:
            raise credentials_exception

        # Block pre-MFA waiting-room tokens from acting as authenticated sessions
        if payload.get("token_use") == "mfa_challenge" or payload.get("is_mfa_verified") is False:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="MFA verification required.",
                headers={"WWW-Authenticate": "Bearer"},
            )

        # Load permissions for role (short-TTL cache, invalidated on role-permission changes)
        permission_names = _get_cached_role_permissions(db, role)
        
        # Handle Enum conversion safely
        sub_status = payload.get("subscription_status")
        if sub_status:
             sub_status = SubscriptionStatus(sub_status)

        token_data = TokenData(
            email=email,
            user_id=user_id,
            role=UserRole(role),
            permissions=permission_names,
            customer_id=payload.get("customer_id"),
            has_all_entity_access=payload.get("has_all_entity_access"),
            entity_ids=payload.get("entity_ids", []),
            must_change_password=payload.get("must_change_password"),
            is_mfa_verified=bool(payload.get("is_mfa_verified", True)),
            subscription_status=sub_status,
            must_accept_policies=payload.get("must_accept_policies"),
            last_accepted_legal_version=payload.get("last_accepted_legal_version"),
            has_custody_module=payload.get("has_custody_module", True),
            has_issuance_module=payload.get("has_issuance_module", False),
            has_quotation_module=payload.get("has_quotation_module", True),
            has_reconciliation_module=payload.get("has_reconciliation_module", True),
            can_email_inbox=payload.get("can_email_inbox", True),
            customer_name=payload.get("customer_name"),
            subscription_end_date=payload.get("subscription_end_date"),
        )
    except HTTPException:
        raise
    except (JWTError, ValueError):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload or subscription status.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    # 3. Verify User Exists and is Active
    user = crud_user.get(db, user_id)
    if user is None or user.is_deleted:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User account is inactive or deleted.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    # 4. Synchronize live password policy, subscription status & module entitlements from DB
    from app.core.trial_guard import is_trial_customer, is_trial_plan_name, set_request_trial_context
    set_request_trial_context(False, None)
    is_so = (token_data.role == UserRole.SYSTEM_OWNER)
    if not is_so:
        token_data.must_change_password = bool(user.must_change_password)
        if token_data.customer_id is None and user.customer_id is not None:
            token_data.customer_id = user.customer_id
    if user.customer:
        if not is_so and getattr(user.customer, "status", None):
            live_status_val = user.customer.status.value if hasattr(user.customer.status, "value") else str(user.customer.status)
            try:
                token_data.subscription_status = SubscriptionStatus(live_status_val)
            except ValueError:
                pass
        if getattr(user.customer, "end_date", None):
            token_data.subscription_end_date = user.customer.end_date.isoformat()
        if user.customer.subscription_plan:
            plan = user.customer.subscription_plan
            token_data.has_custody_module = is_so or bool(plan.has_custody_module)
            token_data.has_issuance_module = is_so or bool(plan.has_issuance_module)
            token_data.has_quotation_module = is_so or bool(plan.has_quotation_module)
            token_data.has_reconciliation_module = is_so or bool(plan.has_reconciliation_module)
            token_data.can_email_inbox = is_so or bool(getattr(plan, 'can_email_inbox', True))
            if not is_so and (is_trial_plan_name(getattr(plan, "name", None)) or is_trial_customer(db, user.customer.id)):
                set_request_trial_context(True, user.customer.id)
        elif not is_so and is_trial_customer(db, user.customer.id):
            set_request_trial_context(True, user.customer.id)
        if not token_data.customer_name and user.customer.name:
            token_data.customer_name = user.customer.name
    
    return token_data


def get_current_active_user(current_user: TokenData = Depends(get_current_user)) -> TokenData:
    """Ensures user is authenticated and enforces password change policy."""
    if current_user is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    
    if current_user.role != UserRole.SYSTEM_OWNER and current_user.must_change_password:
         raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You must change your password on first login."
        )
    return current_user


def check_subscription_status(current_user: TokenData = Depends(get_current_active_user)) -> TokenData:
    """Blocks access if subscription is EXPIRED (skips for System Owner)."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
        
    if current_user.subscription_status == SubscriptionStatus.EXPIRED:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is expired. Access is denied. Please contact the system owner to renew."
        )
    return current_user


def check_for_read_only_mode(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks write access if subscription is in GRACE period."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
        
    if current_user.subscription_status == SubscriptionStatus.GRACE:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Subscription is in grace period. Write operations are disabled. Access is read-only."
        )
    return current_user


def get_current_system_owner(current_user: TokenData = Depends(get_current_active_user)) -> TokenData:
    """Restricts access to System Owners only."""
    if current_user.role != UserRole.SYSTEM_OWNER:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Not enough privileges: Requires System Owner role."
        )
    return current_user


def get_current_corporate_admin_context(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Restricts access to Corporate Admins and ensures data integrity."""
    if current_user.role != UserRole.CORPORATE_ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Not enough privileges: Requires Corporate Admin role."
        )
    if current_user.customer_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Corporate Admin user is not associated with a customer. Data integrity error."
        )
    return current_user


def get_current_approver_context(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Allows Corporate Admins and Checkers to perform approval actions on issuance requests."""
    allowed_roles = [UserRole.CORPORATE_ADMIN, UserRole.CHECKER]
    if current_user.role not in allowed_roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Not enough privileges: Requires Corporate Admin or Checker role."
        )
    if current_user.customer_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="User is not associated with a customer. Data integrity error."
        )
    return current_user


def get_current_treasury_context(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Restricts execution actions (reserve, issue, release, submit, cancel) to End Users only.
    Corporate Admins are managers who view and approve but do not execute."""
    if current_user.role != UserRole.END_USER:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Not enough privileges: Requires End User (Treasury Officer) role to execute this action."
        )
    if current_user.customer_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="User is not associated with a customer. Data integrity error."
        )
    return current_user


def get_issuance_read_context(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Allows End Users, Corporate Admins, and Checkers to view issuance data (read-only access)."""
    allowed_roles = [UserRole.END_USER, UserRole.CORPORATE_ADMIN, UserRole.CHECKER]
    if current_user.role not in allowed_roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Not enough privileges: Requires End User, Corporate Admin, or Checker role."
        )
    if current_user.customer_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="User is not associated with a customer. Data integrity error."
        )
    return current_user


def get_verified_user(current_user: TokenData = Depends(get_current_active_user)) -> TokenData:
    """Ensures user has completed MFA if required."""
    if not current_user.is_mfa_verified:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="MFA_REQUIRED: Please verify your device via the code sent to your email."
        )
    return current_user

class HasPermission:
    """Dependency to check for specific permissions."""
    def __init__(self, permission_name: str):
        self.permission_name = permission_name

    def __call__(self, current_user: TokenData = Depends(get_current_active_user)) -> TokenData:
        if current_user.role == UserRole.SYSTEM_OWNER and self.permission_name.startswith("system_owner:"):
            return current_user
        if self.permission_name not in current_user.permissions:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Not enough permissions: Missing '{self.permission_name}'."
            )
        return current_user


# --- Module Access Guards ---

def require_issuance_module(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks access if the customer's subscription does not include the LG Issuance module."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not current_user.has_issuance_module:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription does not include the LG Issuance module."
        )
    return current_user


def require_custody_module(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks access if the customer's subscription does not include the LG Custody module."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not current_user.has_custody_module:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription does not include the LG Custody module."
        )
    return current_user


def require_issuance_or_custody_module(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Allows access if the customer has EITHER the Issuance or Custody module.
    Used as the router-level guard for shared endpoints (Approval Center, change requests, etc.)."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not current_user.has_issuance_module and not current_user.has_custody_module:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription does not include any active modules."
        )
    return current_user


def require_quotation_module(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks access if the customer's subscription does not include the Quotations module."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not current_user.has_quotation_module:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription does not include the FX & T-Bill Quotation module."
        )
    return current_user


def require_reconciliation_module(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks access if the customer's subscription does not include the Bank Reconciliation module."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not current_user.has_reconciliation_module:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription does not include the Bank Reconciliation module."
        )
    return current_user


def require_email_inbox_feature(current_user: TokenData = Depends(check_subscription_status)) -> TokenData:
    """Blocks access if the customer's subscription does not include the Smart Inbox feature."""
    if current_user.role == UserRole.SYSTEM_OWNER:
        return current_user
    if not getattr(current_user, 'can_email_inbox', True):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Your subscription plan does not include the Smart Inbox feature."
        )
    return current_user