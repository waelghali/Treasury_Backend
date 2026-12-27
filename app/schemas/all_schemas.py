# app/schemas/all_schemas.py
from pydantic import BaseModel, EmailStr, Field, model_validator, computed_field, field_validator, ConfigDict
from datetime import datetime, date, timedelta
from typing import Optional, List, Dict, Any, Union, Literal
from enum import Enum
from uuid import UUID
import os
import logging
from decimal import Decimal
import re
from app.constants import UserRole, GlobalConfigKey, ConfigScope, ApprovalRequestStatusEnum, LgStatusEnum, LgTypeEnum, LgOperationalStatusEnum, SubscriptionStatus, DOCUMENT_TYPE_ORIGINAL_LG, LegalArtifactType

logger = logging.getLogger(__name__)

class BaseSchema(BaseModel):
    id: int
    created_at: datetime
    updated_at: Optional[datetime] = None
    is_deleted: bool
    deleted_at: Optional[datetime] = None

    class Config:
        from_attributes = True

class SubscriptionPlanBase(BaseModel):
    name: str = Field(..., min_length=3, max_length=100, description="Name of the subscription plan")
    description: Optional[str] = Field(None, max_length=500, description="Description of the subscription plan")
    duration_months: int = Field(..., ge=1, description="Duration of the plan in months (e.g., 1 for monthly, 12 for annual)")
    monthly_price: float = Field(..., ge=0, description="Monthly price of the plan")
    annual_price: float = Field(..., ge=0, description="Annual price of the plan (should be less than monthly_price * duration_months)")
    max_users: int = Field(..., ge=1, description="Maximum number of users allowed under this plan")
    max_records: int = Field(..., ge=0, description="Maximum number of records (e.g., LGs) allowed under this plan")
    can_maker_checker: bool = Field(False, description="Enables maker-checker workflow for customers on this plan")
    can_multi_entity: bool = Field(False, description="Enables multi-entity support for customers on this plan")
    can_ai_integration: bool = Field(False, description="Enables AI integration features for customers on this plan")
    can_image_storage: bool = Field(False, description="Enables image storage features for customers on this plan")
    
    # NEW: Modular Subscription Toggles
    has_custody_module: bool = Field(True, description="Allows access to Phase 1: LG Custody module")
    has_issuance_module: bool = Field(False, description="Allows access to Phase 2: LG Issuance module")
    has_quotation_module: bool = Field(False, description="Allows access to FX & T-Bill Quotation module")
    has_reconciliation_module: bool = Field(False, description="Allows access to Bank Reconciliation module")
    max_issuance_records: int = Field(0, ge=0, description="Maximum number of Issued LG records allowed under this plan")
    max_checker_users: int = Field(0, ge=0, description="Maximum number of users allowed with the CHECKER role specifically")
    
    # NEW: Grace period in days
    grace_period_days: int = Field(30, ge=0, description="Grace period in days after subscription end date.")

class SubscriptionPlanCreate(SubscriptionPlanBase):
    pass

class SubscriptionPlanUpdate(SubscriptionPlanBase):
    name: Optional[str] = Field(None, min_length=3, max_length=100)
    description: Optional[str] = Field(None, max_length=500)
    duration_months: Optional[int] = Field(None, ge=1)
    monthly_price: Optional[float] = Field(None, ge=0)
    annual_price: Optional[float] = Field(None, ge=0)
    max_users: Optional[int] = Field(None, ge=1)
    max_records: Optional[int] = Field(None, ge=0)
    can_maker_checker: Optional[bool] = None
    can_multi_entity: Optional[bool] = None
    can_ai_integration: Optional[bool] = None
    can_image_storage: Optional[bool] = None
    
    # NEW: Modular Subscription Toggles
    has_custody_module: Optional[bool] = None
    has_issuance_module: Optional[bool] = None
    has_quotation_module: Optional[bool] = None
    has_reconciliation_module: Optional[bool] = None
    max_issuance_records: Optional[int] = Field(None, ge=0)
    max_checker_users: Optional[int] = Field(None, ge=0)
    
    # NEW: Grace period update
    grace_period_days: Optional[int] = Field(None, ge=0)

class SubscriptionPlanOut(SubscriptionPlanBase, BaseSchema):
    pass

class CustomerEntityBase(BaseModel):
    entity_name: str = Field(..., min_length=1, max_length=100, description="Name of the customer entity")
    # Updated: code is now mandatory and fixed length 4 in the models, reflected in schemas
    address: str = Field(..., min_length=1, max_length=250, description="The physical address of the customer entity (required for bank form filling)")
    commercial_register_number: Optional[str] = Field(None, max_length=50, description="The commercial register number of the entity")
    tax_id: Optional[str] = Field(None, max_length=50, description="The tax identification number of the entity")
    code: str = Field(..., min_length=4, max_length=4, pattern=r"^[A-Z0-9]{4}$", description="Unique 4-character code for the entity, used in LG instruction serialization")
    contact_person: Optional[str] = Field(None, max_length=100, description="Main contact person for this entity")
    contact_email: Optional[EmailStr] = Field(None, description="Contact email for this entity")
    is_active: bool = Field(True, description="Whether the entity is currently active")

class CustomerEntityCreate(CustomerEntityBase):
    pass

class CustomerEntityUpdate(CustomerEntityBase):
    entity_name: Optional[str] = Field(None, min_length=1, max_length=100)
    address: Optional[str] = Field(None, max_length=250, description="The physical address of the customer entity")
    # Updated: code field for update
    code: Optional[str] = Field(None, min_length=4, max_length=4, pattern=r"^[A-Z0-9]{4}$", description="Unique 4-character code for the entity, used in LG instruction serialization (optional on creation, auto-generated)")
    contact_person: Optional[str] = Field(None, max_length=100)
    contact_email: Optional[EmailStr] = None
    is_active: Optional[bool] = None
class CustomerEntityOut(CustomerEntityBase, BaseSchema):
    address: Optional[str] = Field(None, max_length=250, description="The physical address of the customer entity")
    customer_id: int

class LoginRequest(BaseModel):
    email: EmailStr = Field(..., description="User's email address")
    password: str = Field(..., description="User's password")
    device_id: str                      # Mandatory for device tracking
    device_name: Optional[str] = None    # Friendly name for the device
    remember_me: bool = False            # User choice to trust this device
    website_url: Optional[str] = Field(None, description="Perimeter anti-bot honeypot trap")

class VerifyMFARequest(BaseModel):
    email: EmailStr
    mfa_code: str
    device_id: str
    mfa_session_token: str
    remember_me: bool = False  

class ChangePasswordRequest(BaseModel):
    current_password: str = Field(..., description="User's current password")
    new_password: str = Field(..., description="User's new password, complexity enforced by business logic.")
    confirm_new_password: str = Field(..., description="Confirmation of the new password.")

    @model_validator(mode='after')
    def passwords_match(self) -> 'ChangePasswordRequest':
        if self.new_password != self.confirm_new_password:
            raise ValueError("New password and confirmation do not match.")
        return self
    
    # REMOVED: The password policy validator here is now removed.
    # The password policy is now centralized in the services layer and is configuration-driven.
    # This ensures consistency and simplifies maintenance.


class ForgotPasswordRequest(BaseModel):
    email: EmailStr = Field(..., description="Email address associated with the account to reset.")
    website_url: Optional[str] = Field(None, description="Perimeter anti-bot honeypot trap")

class ResetPasswordRequest(BaseModel):
    token: str = Field(..., description="Password reset token received via email.")
    new_password: str = Field(..., description="New password for the account.")
    confirm_new_password: str = Field(..., description="Confirmation of the new password.")

    @model_validator(mode='after')
    def passwords_match(self) -> 'ResetPasswordRequest':
        if self.new_password != self.confirm_new_password:
            raise ValueError("New password and confirmation do not match.")
        return self
    
    # REMOVED: The password policy validator here is now removed.
    # The password policy is now centralized in the services layer and is configuration-driven.
    # This ensures consistency and simplifies maintenance.


class UserAccountOut(BaseModel):
    id: int
    email: EmailStr
    role: UserRole
    customer_id: Optional[int] = None
    has_all_entity_access: bool
    must_change_password: bool
    permissions: List[str] = Field([], description="List of permission names associated with the user's role.")
    created_at: datetime
    updated_at: Optional[datetime] = None

    class Config:
        from_attributes = True

class AdminUserUpdate(BaseModel):
    new_password: str = Field(..., description="New password for the user.")
    confirm_new_password: str = Field(..., description="Confirmation of the new password.")
    force_change_on_next_login: bool = Field(True, description="If true, user must change password on next login.")

    @model_validator(mode='after')
    def passwords_match(self) -> 'AdminUserUpdate':
        if self.new_password != self.confirm_new_password:
            raise ValueError("New password and confirmation do not match.")
        return self

    # REMOVED: The password policy validator here is now removed.
    # The password policy is now centralized in the services layer and is configuration-driven.
    # This ensures consistency and simplifies maintenance.


class UserBase(BaseModel):
    email: EmailStr = Field(..., description="User's email address")
    role: UserRole = Field(UserRole.END_USER, description="Role of the user within the system")

class UserCreate(UserBase):
    password: Optional[str] = Field(None, description="User's password, complexity enforced by business logic. If omitted, a high-entropy random password is set and an activation invite is sent.")
    customer_id: Optional[int] = Field(None, description="Customer ID for the user (required for non-SYSTEM_OWNER)")
    has_all_entity_access: bool = Field(True, description="True if user has access to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this user has access to (if has_all_entity_access is False)")
    must_change_password: bool = Field(True, description="True if user must change password on next login")

    @model_validator(mode='after')
    def validate_entity_access_and_customer_id(self):
        if self.has_all_entity_access and self.entity_ids:
            raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
        if not self.has_all_entity_access and not self.entity_ids:
            raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self

class UserUpdate(UserBase):
    email: Optional[EmailStr] = Field(None, description="User's email address")
    role: Optional[UserRole] = Field(None, description="Role of the user within the system")
    password: Optional[str] = Field(None, description="User's new password (optional for update), complexity enforced by business logic.")
    customer_id: Optional[int] = Field(None, description="Customer ID for the user (required for non-SYSTEM_OWNER)")
    has_all_entity_access: Optional[bool] = Field(None, description="True if user has access to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this user has access to (if has_all_entity_access is False)")
    must_change_password: Optional[bool] = Field(None, description="True if user must change password on next login")

    @model_validator(mode='after')
    def validate_entity_access(self):
        if self.has_all_entity_access is not None:
            if self.has_all_entity_access and self.entity_ids:
                raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
            if not self.has_all_entity_access and not self.entity_ids:
                raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self

class UserCreateCorporateAdmin(UserBase):
    password: Optional[str] = Field(None, description="User's password, complexity enforced by business logic. If omitted, an activation invite is sent.")
    role: UserRole = Field(..., description="Role of the user within the system (cannot be SYSTEM_OWNER)")
    has_all_entity_access: bool = Field(True, description="True if user has access to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this user has access to (if has_all_entity_access is False)")
    must_change_password: bool = Field(True, description="True if user must change password on next login")

    @model_validator(mode='after')
    def validate_corporate_admin_create(self):
        if self.role not in [UserRole.CORPORATE_ADMIN, UserRole.END_USER, UserRole.CHECKER, UserRole.VIEWER]:
            raise ValueError(f"Corporate Admins cannot create users with '{self.role.value}' role.")
        if self.has_all_entity_access and self.entity_ids:
            raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
        if not self.has_all_entity_access and not self.entity_ids:
            raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self
        
class UserUpdateCorporateAdmin(UserBase):
    email: Optional[EmailStr] = Field(None, description="User's email address")
    role: Optional[UserRole] = Field(None, description="Role of the user within the system (cannot be SYSTEM_OWNER)")
    password: Optional[str] = Field(None, description="User's new password (optional for update), complexity enforced by business logic.")
    has_all_entity_access: Optional[bool] = Field(None, description="True if user has access to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this user has access to (if has_all_entity_access is False)")
    must_change_password: Optional[bool] = Field(None, description="True if user must change password on next login")

    @model_validator(mode='after')
    def validate_corporate_admin_update(self):
        if self.role is not None and self.role not in [UserRole.CORPORATE_ADMIN, UserRole.END_USER, UserRole.CHECKER, UserRole.VIEWER]:
            raise ValueError(f"Corporate Admins cannot update users to have the '{self.role.value}' role.")
        if self.has_all_entity_access is not None:
            if self.has_all_entity_access and self.entity_ids:
                raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
            if not self.has_all_entity_access and self.entity_ids is None:
                raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self
        
class UserOut(UserBase, BaseSchema):
    customer_id: Optional[int] = None
    has_all_entity_access: bool
    must_change_password: bool
    entities_with_access: List[CustomerEntityOut] = []

    maker_user_email: Optional[EmailStr] = None
    checker_user_email: Optional[EmailStr] = None

class TrialRegistrationBase(BaseModel):
    organization_name: str = Field(..., description="Organization name from the registration form.")
    organization_address: str = Field(..., description="Organization address from the registration form.")
    contact_admin_name: str = Field(..., description="Name of the contact person/super admin.")
    contact_phone: str = Field(..., description="Contact phone number.")
    admin_email: EmailStr = Field(..., description="Email of the super admin.")
    entities_count: str = Field(..., description="Number of entities ('One' or 'Multiple').")
    requested_modules: List[str] = Field(default=["custody"], description="List of requested modules: 'custody', 'issuance', 'quotations', 'reconciliation'.")
    commercial_register_document_path: Optional[str] = Field(default=None, description="Path to the uploaded commercial register document (optional for trial sandbox).")
    accepted_terms_version: float = Field(..., description="Version of the terms accepted by the user.")

class TrialRegistrationCreate(TrialRegistrationBase):
    pass

class TrialRegistrationOut(TrialRegistrationBase, BaseSchema):
    status: str
    commercial_register_document_path: Optional[str] = None
    customer_id: Optional[int] = None
    accepted_terms_version: float
    accepted_terms_ip: Optional[str] = None
    trial_insights: Optional[Dict[str, Any]] = None

class CustomerCoreCreate(BaseModel):
    name: str = Field(..., min_length=3, max_length=150, description="Customer organization name")
    address: Optional[str] = Field(None, max_length=250, description="Customer organization address")
    contact_email: EmailStr = Field(..., description="Primary contact email for the customer")
    contact_phone: Optional[str] = Field(None, max_length=50, description="Primary contact phone for the customer")
    subscription_plan_id: int = Field(..., description="ID of the subscription plan assigned to this customer")

class CustomerBase(BaseModel):
    name: str = Field(..., min_length=3, max_length=150, description="Customer organization name")
    address: Optional[str] = Field(None, max_length=250, description="Customer organization address")
    contact_email: EmailStr = Field(..., description="Primary contact email for the customer")
    contact_phone: Optional[str] = Field(None, max_length=50, description="Primary contact phone for the customer")
    subscription_plan_id: int = Field(..., description="ID of the subscription plan assigned to this customer")
    # NEW: Add subscription lifecycle fields
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    status: Optional[SubscriptionStatus] = None

class CustomerCreate(CustomerBase):
    # Remove subscription fields from creation schema as they are set by the backend
    start_date: Any = Field(None, exclude=True)
    end_date: Any = Field(None, exclude=True)
    status: Any = Field(None, exclude=True)
    initial_corporate_admin: UserCreate = Field(..., description="Details for the initial Corporate Admin user")
    initial_entities: Optional[List[CustomerEntityCreate]] = Field([], description="Optional list of initial entities for the customer")

class CustomerUpdate(CustomerBase):
    name: Optional[str] = Field(None, min_length=3, max_length=150)
    address: Optional[str] = Field(None, max_length=250)
    contact_email: Optional[EmailStr] = None
    contact_phone: Optional[str] = Field(None, max_length=50)
    subscription_plan_id: Optional[int] = None
    domains: Optional[List[str]] = Field(None, description="List of email domains for this customer (e.g., ['acmecorp.com', 'acme-group.com'])")
    # NEW: Prevent updating these fields via API as they are managed by the system
    start_date: Any = Field(None, exclude=True)
    end_date: Any = Field(None, exclude=True)
    status: Any = Field(None, exclude=True)

class CustomerOut(CustomerBase, BaseSchema):
    subscription_plan: SubscriptionPlanOut
    entities: List[CustomerEntityOut] = []
    users: List[UserOut] = []
    customer_email_settings: Optional["CustomerEmailSettingOut"] = None
    templates: List["TemplateOut"] = []
    domains: Optional[List[str]] = Field(None, description="List of email domains for this customer")
    # NEW: Expose subscription lifecycle fields
    start_date: datetime
    end_date: datetime
    status: SubscriptionStatus
    active_user_count: int
    active_checker_count: int
    active_lg_count: int
    active_issuance_lg_count: int

class GlobalConfigurationBase(BaseModel):
    key: GlobalConfigKey = Field(..., description="Unique key for the configuration setting")
    value_min: Optional[str] = Field(None, description="Minimum allowed value for this setting (as string)")
    value_max: Optional[str] = Field(None, description="Maximum allowed value for this setting (as string)")
    value_default: Optional[str] = Field(None, description="Default value for this setting (as string)")
    unit: Optional[str] = Field(None, max_length=50, description="Unit of the setting (e.g., 'days', 'percentage', 'boolean')")
    description: Optional[str] = Field(None, max_length=500, description="Description of the configuration setting")
    module_tags: Optional[List[str]] = Field(None, description="Module tags: null=system, e.g. ['custody'], ['issuance'], ['custody','issuance']")
    config_scope: Optional[ConfigScope] = Field(None, description="Ownership/visibility scope of the configuration")

class GlobalConfigurationCreate(GlobalConfigurationBase):
    pass

class GlobalConfigurationUpdate(GlobalConfigurationBase):
    key: Optional[GlobalConfigKey] = Field(None, description="Unique key for the configuration setting")
    value_min: Optional[str] = None
    value_max: Optional[str] = None
    value_default: Optional[str] = None
    unit: Optional[str] = None
    description: Optional[str] = None
    config_scope: Optional[ConfigScope] = None

class GlobalConfigurationOut(GlobalConfigurationBase, BaseSchema):
    pass

class CustomerConfigurationBase(BaseModel):
    global_config_id: int = Field(..., description="ID of the GlobalConfiguration being overridden")
    configured_value: str = Field(..., description="The value set by the customer, overriding the global default")

class CustomerConfigurationCreate(CustomerConfigurationBase):
    customer_id: Optional[int] = Field(None, description="ID of the customer")

class CustomerConfigurationUpdate(BaseModel):
    configured_value: str = Field(..., description="The new value for the customer's configuration")

class CustomerConfigurationOut(BaseSchema):
    id: Optional[int] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    is_deleted: Optional[bool] = None
    deleted_at: Optional[datetime] = None
    
    customer_id: int
    global_config_id: int
    configured_value: Optional[str] = None
    
    global_config_key: GlobalConfigKey = Field(..., description="Key of the global configuration")
    global_value_min: Optional[str] = Field(None, description="Minimum allowed value from global config")
    global_value_max: Optional[str] = Field(None, description="Maximum allowed value from global config")
    global_value_default: Optional[str] = Field(None, description="Default value from global config")
    global_unit: Optional[str] = Field(None, description="Unit from global config")
    global_description: Optional[str] = Field(None, description="Description from global config")
    
    effective_value: str = Field(..., description="The effective value for the customer (configured_value if present, else global_value_default)")
    global_module_tags: Optional[List[str]] = Field(None, description="Module tags from the global configuration")
    global_config_scope: Optional[ConfigScope] = Field(None, description="Ownership/visibility scope from global configuration")


class EmergencyForcePasswordChangeRequest(BaseModel):
    customer_id: Optional[int] = Field(None, description="Target customer ID, or null for all customer users across the platform.")
    reason: Optional[str] = Field(None, max_length=500, description="Reason recorded in audit logs.")

class BankBase(BaseModel):
    name: str = Field(..., min_length=3, max_length=150, description="Name of the bank")
    address: Optional[str] = Field(None, max_length=250, description="Address of the bank")
    phone_number: Optional[str] = Field(None, max_length=50, description="Phone number of the bank")
    fax: Optional[str] = Field(None, max_length=50, description="Fax number of the bank")
    former_names: Optional[List[str]] = Field(None, description="Former names of the bank (list of strings)")
    swift_code: Optional[str] = Field(None, min_length=8, max_length=11, description="SWIFT/BIC code of the bank")
    short_name: Optional[str] = Field(None, max_length=50, description="Short name of the bank")
    email_domain: Optional[str] = Field(None, max_length=100, description="Email domain of the bank (e.g., 'cibeg.com')")
    portal_access_enabled: Optional[bool] = Field(True, description="Whether trading portal / dealer desk access is enabled for this bank")
    allow_dealer_comments: Optional[bool] = Field(True, description="Whether dealers quoting for this bank can enter free-text notes/comments")
    allow_dealer_feedback: Optional[bool] = Field(True, description="Whether dealers quoting for this bank are allowed to submit terminal feedback / see feedback button")
    allow_dealer_mobile_alerts: Optional[bool] = Field(True, description="Whether dealers quoting for this bank are allowed to receive mobile push alerts or see pairing banners")
    allow_manual_recording: Optional[bool] = Field(False, description="Whether corporate users can manually record offline quotes/deals for this bank without platform emails/handshakes")

class BankCreate(BankBase):
    pass

class BankUpdate(BankBase):
    name: Optional[str] = Field(None, min_length=3, max_length=150)
    address: Optional[str] = None
    phone_number: Optional[str] = None
    fax: Optional[str] = None
    former_names: Optional[List[str]] = None
    swift_code: Optional[str] = Field(None, min_length=8, max_length=11)
    short_name: Optional[str] = None
    email_domain: Optional[str] = None
    portal_access_enabled: Optional[bool] = None
    allow_dealer_comments: Optional[bool] = None
    allow_dealer_feedback: Optional[bool] = None
    allow_dealer_mobile_alerts: Optional[bool] = None
    allow_manual_recording: Optional[bool] = None

class BankOut(BankBase, BaseSchema):
    dealer_count: Optional[int] = Field(0, description="Total active enrolled dealers under this bank")

class TemplateBase(BaseModel):
    name: str = Field(..., min_length=3, max_length=100, description="Name of the template")
    template_type: str = Field(..., description="Type of template (e.g., 'EMAIL', 'LETTER', 'PDF_ATTACHMENT')")
    action_type: str = Field(..., description="Action it relates to (e.g., 'LG_EXTENSION', 'LG_RELEASE')")
    content: str = Field(..., description="The actual content of the template (e.g., HTML for email, Markdown for letter)")
    is_global: bool = Field(True, description="True if universal, False if customer-specific")
    customer_id: Optional[int] = Field(None, description="Null if is_global is True, links to Customer if customer-specific")
    is_notification_template: bool = Field(False, description="True if this template is for email notifications.")
    is_default: bool = Field(False, description="True if this is the default template for its scope and action type.")
    subject: Optional[str] = Field(None, description="Subject line of the template (for emails).")
    
    @model_validator(mode='after')
    def validate_global_customer_id(self):
        if self.is_global and self.customer_id is not None:
            raise ValueError("customer_id must be null if is_global is true.")
        if not self.is_global and self.customer_id is None:
            raise ValueError("customer_id must be provided if is_global is false (customer-specific template).")
        return self

class TemplateCreate(TemplateBase):
    pass

class TemplateUpdate(TemplateBase):
    name: Optional[str] = Field(None, min_length=3, max_length=100)
    template_type: Optional[str] = None
    action_type: Optional[str] = None
    content: Optional[str] = None
    is_global: Optional[bool] = None
    customer_id: Optional[int] = None
    is_notification_template: Optional[bool] = None
    is_default: Optional[bool] = None
    subject: Optional[str] = None

class TemplateOut(TemplateBase, BaseSchema):
    customer_name: Optional[str] = None

class CurrencyBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Full name of the currency")
    iso_code: str = Field(..., min_length=3, max_length=3, description="ISO 4217 currency code (e.g., 'USD')")
    symbol: Optional[str] = Field(None, max_length=10, description="Currency symbol (e.g., '$')")

class CurrencyCreate(CurrencyBase):
    pass

class CurrencyUpdate(CurrencyBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    iso_code: Optional[str] = Field(None, min_length=3, max_length=3)
    symbol: Optional[str] = None

class CurrencyOut(CurrencyBase, BaseSchema):
    pass

class LgTypeBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the LG Type")
    description: Optional[str] = Field(None, max_length=250, description="Description of the LG Type")

class LgTypeCreate(LgTypeBase):
    pass

class LgTypeUpdate(LgTypeBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None

class LgTypeOut(LgTypeBase, BaseSchema):
    pass

class RuleBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the rule set")
    description: Optional[str] = Field(None, max_length=250, description="Description of the rule set")

class RuleCreate(RuleBase):
    pass

class RuleUpdate(RuleBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None

class RuleOut(RuleBase, BaseSchema):
    pass

class IssuingMethodBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the issuing method")
    description: Optional[str] = Field(None, max_length=250, description="Description of the issuing method")

class IssuingMethodCreate(IssuingMethodBase):
    pass

class IssuingMethodUpdate(IssuingMethodBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None

class IssuingMethodOut(IssuingMethodBase, BaseSchema):
    pass

class LgStatusBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the LG Status")
    description: Optional[str] = Field(None, max_length=250, description="Description of the LG Status")

class LgStatusCreate(LgStatusBase):
    pass

class LgStatusUpdate(LgStatusBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None

class LgStatusOut(LgStatusBase, BaseSchema):
    pass

class LgOperationalStatusBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the LG Operational Status")
    description: Optional[str] = Field(None, max_length=250, description="Description of the LG Operational Status")

class LgOperationalStatusCreate(LgOperationalStatusBase):
    pass

class LgOperationalStatusUpdate(LgOperationalStatusBase):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None

class LgOperationalStatusOut(LgOperationalStatusBase, BaseSchema):
    pass

class LGCategoryBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the LG category")
    code: Optional[str] = Field(None, max_length=2, description="Unique 1-2 character code for the category")
    extra_field_name: Optional[str] = Field(None, max_length=100, description="Name for an optional extra field for LGs in this category")
    is_mandatory: bool = Field(False, description="Whether the extra field is mandatory for LGs in this category")
    communication_list: Optional[List[EmailStr]] = Field(None, description="List of email addresses for communication (JSON array of strings)")
    
    customer_id: Optional[int] = Field(None, description="The ID of the customer for customer-specific categories. Null for universal categories.")
    is_default: bool = Field(False, description="Whether this is a default category for its scope (global or customer-specific).")

    has_all_entity_access: bool = Field(True, description="True if category applies to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this category applies to (if has_all_entity_access is False)")

    @model_validator(mode='after')
    def normalize_extra_field(self):
        if self.extra_field_name is not None:
            cleaned = self.extra_field_name.strip()
            self.extra_field_name = cleaned if cleaned else None
        if not self.extra_field_name:
            self.is_mandatory = False
        return self

    @model_validator(mode='after')
    def validate_code_format(self):
        if self.code is not None:
            cleaned = self.code.strip()
            if not cleaned:
                self.code = None
            elif not cleaned.isalnum() or not (1 <= len(cleaned) <= 2):
                raise ValueError("Category code must be 1 or 2 alphanumeric characters.")
            else:
                self.code = cleaned.upper()
        return self

    @model_validator(mode='after')
    def validate_entity_access(self):
        # Default categories must apply to all entities
        if self.is_default and self.has_all_entity_access is False:
            raise ValueError("A default category must apply to all entities ('has_all_entity_access' must be True).")

        # Consistency check between has_all_entity_access and entity_ids
        if self.has_all_entity_access is not None:
            if self.has_all_entity_access and self.entity_ids:
                raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
            if not self.has_all_entity_access and not self.entity_ids:
                raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self

class LGCategoryCreate(LGCategoryBase):
    pass

class LGCategoryUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    code: Optional[str] = Field(None, max_length=2)
    extra_field_name: Optional[str] = Field(None, max_length=100)
    is_mandatory: Optional[bool] = None
    communication_list: Optional[List[EmailStr]] = None
    
    # FIX: Add the missing 'is_default' field to the schema
    is_default: Optional[bool] = None
    
    has_all_entity_access: Optional[bool] = Field(None, description="True if category applies to all entities under their customer, False if restricted to specific entities")
    entity_ids: Optional[List[int]] = Field(None, description="List of customer entity IDs this category applies to (if has_all_entity_access is False)")

    @model_validator(mode='after')
    def normalize_extra_field(self):
        if self.extra_field_name is not None:
            cleaned = self.extra_field_name.strip()
            self.extra_field_name = cleaned if cleaned else None
            if not self.extra_field_name:
                self.is_mandatory = False
        return self

    @model_validator(mode='after')
    def validate_code_format(self):
        if self.code is not None:
            cleaned = self.code.strip()
            if not cleaned:
                self.code = None
            elif not cleaned.isalnum() or not (1 <= len(cleaned) <= 2):
                raise ValueError("Category code must be 1 or 2 alphanumeric characters.")
            else:
                self.code = cleaned.upper()
        return self

    @model_validator(mode='after')
    def validate_entity_access(self):
        if self.is_default is True and self.has_all_entity_access is False:
            raise ValueError("A default category must apply to all entities ('has_all_entity_access' must be True).")
        if self.has_all_entity_access is not None:
            if self.has_all_entity_access and self.entity_ids:
                raise ValueError("Cannot provide specific entity_ids when has_all_entity_access is True.")
            if not self.has_all_entity_access and not self.entity_ids:
                raise ValueError("Must provide specific entity_ids when has_all_entity_access is False.")
        return self

class LGCategoryOut(BaseModel):
    id: int
    name: str
    code: Optional[str] = None
    extra_field_name: Optional[str] = None
    is_mandatory: bool = False
    communication_list: Optional[List[EmailStr]] = None
    
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    is_default: bool = False

    is_deleted: bool = False
    created_at: datetime
    updated_at: Optional[datetime] = None
    
    # Helper field to maintain compatibility with existing API logic
    @computed_field
    @property
    def type(self) -> str:
        return "universal" if self.customer_id is None else "customer"
    
    has_all_entity_access: bool
    entities_with_access: List[CustomerEntityOut] = []
    lg_count: int = Field(0, description="The number of active LG records assigned to this category.")

    class Config:
        from_attributes = True

class InternalOwnerContactBase(BaseModel):
    email: EmailStr = Field(..., description="Email of the internal owner contact person")
    phone_number: str = Field(..., description="Phone number of the internal owner")
    internal_id: Optional[str] = Field(None, max_length=10, description="Optional internal ID for the owner")
    manager_email: EmailStr = Field(..., description="Manager's email of the internal owner")

class InternalOwnerContactCreate(InternalOwnerContactBase):
    pass

class InternalOwnerContactOut(InternalOwnerContactBase, BaseSchema):
    customer_id: int
    # NEW: Add the dynamically computed fields to the schema so Pydantic will include them
    owned_lgs_count: int = Field(0, description="The number of active LG records assigned to this owner")
    owned_lgs_total_count: int = Field(0, description="The total number of non-deleted LG records assigned to this owner")

class PermissionBase(BaseModel):
    name: str = Field(..., description="Unique name of the permission (e.g., 'customer:create')")
    description: Optional[str] = Field(None, description="Description of what the permission allows")

class PermissionCreate(PermissionBase):
    pass

class PermissionOut(BaseModel):
    id: int
    name: str
    description: Optional[str] = None

    class Config:
        from_attributes = True

class RolePermissionBase(BaseModel):
    role: str = Field(..., description="The role name (e.g., 'system_owner')")
    permission_id: int = Field(..., description="ID of the permission granted to the role")

class RolePermissionCreate(RolePermissionBase):
    pass

class RolePermissionOut(RolePermissionBase):
    id: int
    permission: PermissionOut

    class Config:
        from_attributes = True

class ApprovalRequestBase(BaseModel):
    id: Optional[int] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    entity_type: str = Field(..., description="Type of entity requiring approval (e.g., 'LGRecord', 'User', 'InternalOwnerContact')")
    entity_id: Optional[int] = Field(None, description="ID of the entity requiring approval (can be null for bulk/general actions)")
    action_type: str = Field(..., description="Type of action requiring approval (e.g., 'LG_AMEND', 'USER_CREATE')")
    status: ApprovalRequestStatusEnum = Field(ApprovalRequestStatusEnum.PENDING, description="Status of the approval request (PENDING, APPROVED, REJECTED, AUTO_REJECTED_EXPIRED, INVALIDATED_BY_APPROVAL, WITHDRAWN)")
    maker_user_id: int = Field(..., description="ID of the user who initiated the action (Maker)")
    checker_user_id: Optional[int] = Field(None, description="ID of the user who approved/rejected the action (Checker)")
    request_details: Optional[Dict[str, Any]] = Field(None, description="JSON object with details of the requested change")
    lg_record_snapshot: Optional[Dict[str, Any]] = Field(None, description="Snapshot of LGRecord's critical fields at time of request submission (JSON). Reused for other entity snapshots.")
    customer_id: int = Field(..., description="ID of the customer this approval request belongs to")
    reason: Optional[str] = Field(None, description="Reason for rejection or auto-rejection/invalidation")
    withdrawn_at: Optional[datetime] = None 

    class Config:
        from_attributes = True

class ApprovalRequestCreate(ApprovalRequestBase):
    id: Any = Field(None, exclude=True)
    created_at: Any = Field(None, exclude=True)
    updated_at: Any = Field(None, exclude=True)
    status: Any = Field(None, exclude=True)
    maker_user_id: Any = Field(None, exclude=True)
    customer_id: Any = Field(None, exclude=True)

class ApprovalRequestUpdate(BaseModel):
    status: ApprovalRequestStatusEnum = Field(..., description="New status for the approval request (APPROVED, REJECTED)")
    checker_user_id: int = Field(..., description="ID of the user who is approving/rejection")
    reason: Optional[str] = Field(None, description="Reason for rejection")

class AuditLogBase(BaseModel):
    user_id: Optional[int] = Field(None, description="ID of the user who performed the action")
    action_type: str = Field(..., description="Type of action (e.g., CREATE, UPDATE, DELETE, LOGIN)")
    entity_type: str = Field(..., description="Type of entity affected (e.g., Customer, User)")
    entity_id: Optional[int] = Field(None, description="ID of the entity affected")
    details: Optional[Dict[str, Any]] = Field(None, description="Additional details about the action (JSON)")
    ip_address: Optional[str] = Field(None, description="IP address from where the action was performed")
    customer_id: Optional[int] = Field(None, description="ID of the customer associated with the action/entity (for filtering)")
    lg_record_id: Optional[int] = Field(None, description="ID of the LG record associated with the action (for LG lifecycle tracking)")

class AuditLogCreate(AuditLogBase):
    pass

class AuditLogOut(BaseModel):
    id: int
    user_id: Optional[int] = None
    user_name: Optional[str] = None
    action_type: str
    entity_type: str
    entity_id: Optional[int] = None
    lg_number: Optional[str] = None
    entity_name: Optional[str] = None
    details: Optional[Dict[str, Any]] = None
    timestamp: Optional[datetime] = None
    ip_address: Optional[str] = None
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    lg_record_id: Optional[int] = None
    previous_hash: Optional[str] = Field(None, description="Cryptographic SHA-256 hash of previous audit log record")
    entry_hash: Optional[str] = Field(None, description="Cryptographic SHA-256 hash of current audit log record and previous hash")

    class Config:
        from_attributes = True

class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    # NEW: Add the flag for legal artifact acceptance.
    must_accept_policies: Optional[bool] = Field(False, description="True if the user must accept the latest T&C and Privacy Policy before proceeding.")

class TokenData(BaseModel):
    email: Optional[EmailStr] = None
    user_id: Optional[int] = None
    role: Optional[UserRole] = None
    permissions: List[str] = Field([], description="List of permission names associated with the user's role.")
    customer_id: Optional[int] = Field(None, description="NEW: Include customer_id in token data")
    has_all_entity_access: Optional[bool] = Field(True, description="True if user has access to all entities under their customer, False if restricted to specific entities")
    entity_ids: List[int] = Field([], description="List of customer entity IDs this user has access to.")
    must_change_password: Optional[bool] = Field(False, description="True if user must change password on next login.")
    # NEW: Add subscription status to the token payload
    subscription_status: Optional[SubscriptionStatus] = Field(None, description="Current subscription status of the customer.")
    # NEW: Add a legal version to the token payload so it's readily available on the frontend.
    last_accepted_legal_version: Optional[float] = Field(None, description="The version of the legal artifacts last accepted by this user.")

class LGDocumentBase(BaseModel):
    document_type: str = Field(..., description="Type of document (e.g., 'AI_SCAN', 'INTERNAL_SUPPORTING', 'BANK_REPLY', 'AMENDMENT_LETTER', 'DELIVERY_PROOF')") # Added 'AMENDMENT_LETTER', 'DELIVERY_PROOF'
    status: Optional[str] = Field("PENDING", max_length=50, description="The processing status of the document (e.g., PENDING, FINAL, REJECTED).")
    file_name: str = Field(..., description="Original file name of the document")
    file_path: str = Field(..., description="Path or URL to the stored file (e.g., cloud storage URL)")
    mime_type: Optional[str] = Field(None, description="MIME type of the file (e.g., 'application/pdf', 'image/jpeg')")
    lg_instruction_id: Optional[int] = Field(None, description="ID of the LG instruction this document belongs to (e.g., delivery proof, bank reply)")

class LGDocumentCreate(LGDocumentBase):
    pass

class LGDocumentOut(LGDocumentBase, BaseSchema):
    lg_record_id: int
    uploaded_by_user_id: int

    # NEW: Computed field to provide the public URL
    # @computed_field
    # @property
    # def public_file_url(self) -> Optional[str]:
    #     # Ensure os.environ is accessed directly for GCS_BUCKET_NAME within the method
    #     gcs_bucket_name = os.environ.get('GCS_BUCKET_NAME')
    #
    #     if self.file_path and self.file_path.startswith("gs://"):
    #         if not gcs_bucket_name:
    #             logger.warning("GCS_BUCKET_NAME not set in environment. Cannot generate public URL for %s", self.file_path)
    #             return self.file_path # Fallback to gs:// if bucket name not set
    #
    #         # Extract blob name from gs:// URI
    #         parts = self.file_path[len("gs://"):].split('/', 1)
    #         if len(parts) < 2:
    #             logger.warning(f"Invalid gs_uri format for public URL generation: {self.file_path}")
    #             return self.file_path # Return original if malformed
    #
    #         # Use the actual bucket name from env, and the blob path from the URI
    #         blob_path_in_bucket = parts[1]
    #         return f"https://storage.googleapis.com/{gcs_bucket_name}/{blob_path_in_bucket}"
    #     return self.file_path

class LGRecordBase(BaseModel):
    beneficiary_corporate_id: int = Field(..., description="ID of the entity benefiting from the LG")
    # New: lg_sequence_number for new serial format
    lg_sequence_number: Optional[int] = Field(None, ge=1, description="Unique sequential number for LG within a customer entity (auto-generated for new LGs)")
    issuer_name: str = Field(..., description="Name of the LG issuer (person/company bank guarantees)")
    issuer_id: Optional[str] = Field(None, max_length=15, description="Optional identifier for the issuer")
    lg_number: str = Field(..., max_length=64, description="Unique identifier for the Letter of Guarantee")
    
    # --- CRITICAL FIX 1: REMOVE 'ge=0' CONSTRAINT ---
    lg_amount: str = Field(..., description="Original total amount of the LG (can be 0 for liquidated LGs)")
    
    # --- ADD DATE CLEANER VALIDATOR ---
    @field_validator('issuance_date', 'expiry_date', mode='before', check_fields=False)
    @classmethod
    def strip_time_from_date(cls, v):
        """Converts datetime objects (often returned by SQLAlchemy/DBs) to pure date objects."""
        if isinstance(v, datetime):
            return v.date()
        return v

    # --- UPDATED AMOUNT VALIDATOR ---
    @field_validator('lg_amount', mode='before', check_fields=False)
    @classmethod
    def format_lg_amount(cls, v):
        if v is None:
            return None
        try:
            # 1. Convert to float to check the value
            val = float(v)
            
            # 2. Re-implement the 'ge=0' validation check manually
            if val < 0:
                raise ValueError("LG amount cannot be negative.")
            
            # 3. Return as formatted string (e.g., "50000.00") to fix 0E-10 issue
            return f"{val:.2f}"
        except (ValueError, TypeError):
            # If it's not convertible to a number, raise an error or return string
            raise ValueError(f"LG amount must be a valid number, received: {v}")


    lg_currency_id: int = Field(..., description="ID of the currency of the LG amount")
    lg_payable_currency_id: Optional[int] = Field(None, description="ID of the currency in which LG is payable (defaults to LG Currency)")
    issuance_date: date = Field(..., description="Date the LG was issued (DD/MM/YYYY)")
    expiry_date: date = Field(..., description="Date the LG expires")
    auto_renewal: bool = Field(True, description="Indicates if the LG is set to automatically renew")
    # MODIFICATION START: lg_status_id is now Optional for creation, as backend sets default
    lg_status_id: Optional[int] = Field(None, description="Current status of the LG (defaults to 'Valid'). Expected to be set by backend for new LGs.")
    # MODIFICATION END
    lg_operational_status_id: Optional[int] = Field(None, description="ID of LG's operational state (conditional)")
    payment_conditions: Optional[str] = Field(None, max_length=1024, description="Specific conditions related to payment (conditional)")
    description_purpose: str = Field(..., max_length=516, description="General description or purpose of the LG")


    issuing_bank_id: int = Field(..., description="ID of the bank that issued the LG")
    issuing_bank_address: Optional[str] = Field(None, description="Address of the issuing bank")
    issuing_bank_phone: Optional[str] = Field(None, description="Phone number of the issuing bank")
    issuing_bank_fax: Optional[str] = Field(None, max_length=18, description="Fax number of the issuing bank")
    
    # NEW FIELDS for Foreign Banks
    foreign_bank_name: Optional[str] = Field(None, description="Manually entered bank name for foreign banks")
    foreign_bank_country: Optional[str] = Field(None, description="Manually entered country for foreign banks")
    foreign_bank_address: Optional[str] = Field(None, description="Manually entered address for foreign banks")
    foreign_bank_swift_code: Optional[str] = Field(None, description="Manually entered SWIFT code for foreign banks")

    # NEW FIELDS for Advising/Confirming Banks
    advising_status: Optional[str] = Field(None, description="Status of the LG regarding advising/confirmation: 'Not Advised', 'Advised', or 'Confirmed'")
    communication_bank_id: Optional[str] = Field(None, description="ID of the bank that serves as the Advising or Confirming bank")

    issuing_method_id: int = Field(..., description="ID of the method by which LG was issued")
    applicable_rule_id: int = Field(..., description="ID of the set of rules governing the LG")
    applicable_rules_text: Optional[str] = Field(None, max_length=64, description="Free text for rules (conditional)")
    other_conditions: Optional[str] = Field(None, max_length=8000, description="Any other specific conditions not covered elsewhere")
    mandatory_claim_statement: Optional[str] = Field(None, description="Mandatory wording or declaration required to be included in liquidation/claim letters")
    internal_owner_contact_id: int = Field(..., description="ID of the internal owner contact person")

    lg_category_id: int = Field(..., description="ID of the LG Category for internal classification")
    additional_field_values: Optional[Dict[str, Any]] = Field(None, description="Dynamic fields based on selected LGCategory's extra_field_name (JSONB)")
    internal_contract_project_id: Optional[str] = Field(None, max_length=64, description="Internal reference ID for contract/project")
    notes: Optional[str] = Field(None, max_length=1024, description="Free-form notes related to the LG")

    @model_validator(mode='after')
    def validate_lg_dates(self):
        if self.issuance_date and self.expiry_date:
            if self.expiry_date <= self.issuance_date:
                raise ValueError("Expiry Date must be after Issuance Date.")
        return self

    @model_validator(mode='after')
    def validate_conditional_fields(self):
        return self
        
class LGRecordCreate(LGRecordBase):
    lg_type_id: int = Field(..., description="ID of the LG Type.")  # Add this line
    internal_owner_email: EmailStr = Field(..., description="Email of the internal owner contact person")
    internal_owner_phone: str = Field(..., description="Phone number of the internal owner")
    internal_owner_id: Optional[str] = Field(None, max_length=10, description="Optional internal ID for the owner")
    manager_email: EmailStr = Field(..., description="Manager's email of the internal owner")
    internal_owner_contact_id: Any = Field(None, exclude=True)
    lg_sequence_number: Any = Field(None, exclude=True) # Exclude lg_sequence_number from create input as it's auto-generated

    ai_scan_file: Optional[LGDocumentCreate] = Field(None, description="Metadata for the AI Scan File (optional)")
    internal_supporting_document_file: Optional[LGDocumentCreate] = Field(None, description="Metadata for the Internal Supporting Document (optional)")


class LGRecordUpdate(BaseModel):
    # This schema is used for direct CRUD updates, so we'll add the new fields here.
    expiry_date: Optional[date] = Field(None, description="New expiry date for the LG")
    lg_period_months: Optional[int] = Field(None, description="Recalculated duration of the LG in months")
    lg_amount: Optional[Decimal] = Field(None, ge=0, description="New amount for partial liquidation or decrease")
    lg_status_id: Optional[int] = Field(None, description="New status for release/liquidation")
    
    # NEW fields to allow for amendment updates
    issuer_name: Optional[str] = Field(None, description="New issuer name")
    lg_number: Optional[str] = Field(None, max_length=64, description="New LG number")
    issuance_date: Optional[date] = Field(None, description="New issuance date")
    issuing_bank_id: Optional[int] = Field(None, description="New issuing bank ID")
    issuing_bank_address: Optional[str] = Field(None, description="New issuing bank address")
    mandatory_claim_statement: Optional[str] = Field(None, description="New mandatory claim statement")
    # End NEW fields
    pass

class LGRecordAmendRequest(BaseModel):
    amendment_details: Dict[str, Any] = Field(
        ...,
        description="Dictionary of LGRecord fields to be amended and their new values. "
                    "Keys should match LGRecord model attributes. Example: {'expiry_date': '2025-12-31', 'lg_amount': 50000.0}"
    )
    amendment_document_id: Optional[int] = Field(None, description="The ID of the uploaded amendment document.")
    ai_extracted_data: Optional[Dict[str, Any]] = Field(
        None,
        description="Optional: Data extracted by AI, presented to the user for review. Not directly used for updating LG."
    )
    reason: Optional[str] = Field(None, description="Reason for amending the LG.")

    @model_validator(mode='after')
    def validate_amendment_details(self) -> 'LGRecordAmendRequest':
        allowed_fields = {
            # ... (other allowed fields)
            "lg_amount", "issuance_date", "expiry_date", 
            "issuing_bank_id", "issuing_bank_address", "issuing_bank_phone",
            "issuing_bank_fax", "lg_type_id", "lg_category_id",
            "description_purpose", "other_conditions", "notes",
            "internal_owner_contact_id", "beneficiary_corporate_id",
            "issuing_method_id", "applicable_rule_id", "applicable_rules_text",
            "auto_renewal", "payment_conditions", "lg_operational_status_id",
            "internal_contract_project_id", "issuer_name", "lg_number",
            "mandatory_claim_statement",
            # FIX: Add the lg_currency_id field to the allowed_fields set.
            "lg_currency_id", 
        }
        for field in self.amendment_details.keys():
            if field not in allowed_fields:
                raise ValueError(f"Field '{field}' is not a valid field for amendment.")
        return self

class LGActivateNonOperativeRequest(BaseModel):
    payment_method: str = Field(..., description="Payment method used (e.g., 'Wire', 'Check')")
    currency_id: int = Field(..., description="ID of the Currency for the payment.")
    amount: float = Field(..., gt=0, description="The payment amount.")
    payment_reference: Optional[str] = Field("N/A", max_length=100, description="Wire reference or check number.")
    issuing_bank_id: int = Field(..., description="ID of the Issuing Bank related to the payment.")
    payment_date: date = Field(..., description="Date the payment was made (DD/MM/YYYY).")
    notes: Optional[str] = Field(None, description="Additional notes for the activation.")

    @model_validator(mode='after')
    def validate_payment_date(self):
        if self.payment_date > date.today():
            raise ValueError("Payment date cannot be in the future.")
        return self
    
    # NEW: Custom model_dump to handle date serialization for JSON fields
    def model_dump_for_json(self) -> Dict[str, Any]:
        """
        Custom dump method to ensure date objects are converted to strings.
        """
        data = self.model_dump()
        if isinstance(data.get("payment_date"), date):
            data["payment_date"] = data["payment_date"].isoformat()
        return data

class LGRecordRelease(BaseModel):
    reason: Optional[str] = Field(None, description="Reason for releasing the LG (e.g., contract fulfilled).")
    notes: Optional[str] = Field(None, description="Additional notes for the action.")

class LGRecordLiquidation(BaseModel):
    liquidation_type: str = Field(..., description="Type of liquidation: 'full' or 'partial'.")
    new_amount: Optional[float] = Field(None, description="The new amount of the LG if partial liquidation. Required for partial, ignored for full.")
    reason: Optional[str] = Field(None, description="Reason for liquidating the LG.")
    notes: Optional[str] = Field(None, description="Additional notes for the action.")

class LGRecordDecreaseAmount(BaseModel):
    decrease_amount: float = Field(..., gt=0, description="The amount to decrease the LG by.")
    reason: Optional[str] = Field(None, description="Reason for decreasing the LG amount.")
    notes: Optional[str] = Field(None, description="Additional notes for the action.")

class LGInstructionCancelRequest(BaseModel):
    reason: str = Field(
        ...,
        description="Reason for canceling the instruction.",
        min_length=1,
    )
    declaration_confirmed: bool = Field(
        ...,
        description="Confirmation that the user accepts full responsibility for the cancellation.",
    )

    @model_validator(mode='after')
    def validate_declaration_confirmed(self) -> 'LGInstructionCancelRequest':
        if not self.declaration_confirmed:
            raise ValueError("Declaration must be confirmed to proceed with cancellation.")
        return self


class LGEvidenceCorrectionRequest(BaseModel):
    correction_mode: str = Field(
        ...,
        description="Either 'RECLASSIFY_TO_DELIVERY' (move BANK_REPLY -> DELIVERY_PROOF) or 'CLEAR_EVIDENCE' (void/clear mistaken BANK_REPLY or DELIVERY_PROOF)."
    )
    source_doc_type: str = Field(
        default="BANK_REPLY",
        description="The evidence slot being corrected: 'BANK_REPLY' or 'DELIVERY_PROOF'."
    )
    delivery_date: Optional[date] = Field(
        default=None,
        description="Target delivery date when reclassifying BANK_REPLY to DELIVERY_PROOF."
    )
    reason: str = Field(
        ...,
        min_length=3,
        description="Explanation for the evidence correction request."
    )

    @model_validator(mode='after')
    def validate_correction(self) -> 'LGEvidenceCorrectionRequest':
        if self.correction_mode not in ("RECLASSIFY_TO_DELIVERY", "CLEAR_EVIDENCE"):
            raise ValueError("correction_mode must be 'RECLASSIFY_TO_DELIVERY' or 'CLEAR_EVIDENCE'.")
        if self.source_doc_type not in ("BANK_REPLY", "DELIVERY_PROOF"):
            raise ValueError("source_doc_type must be 'BANK_REPLY' or 'DELIVERY_PROOF'.")
        if self.correction_mode == "RECLASSIFY_TO_DELIVERY" and self.source_doc_type != "BANK_REPLY":
            raise ValueError("RECLASSIFY_TO_DELIVERY is only valid when source_doc_type is 'BANK_REPLY'.")
        if self.delivery_date and self.delivery_date > date.today():
            raise ValueError("Delivery date cannot be in the future.")
        return self

class LGInstructionBase(BaseModel):
    lg_record_id: int = Field(..., description="ID of the LG record this instruction pertains to")
    instruction_type: str = Field(..., description="Type of instruction (e.g., 'EXTENSION', 'RELEASE', 'AMENDMENT', 'ACTIVATION')") # Removed 'REMINDER' as it's a sub-type
    serial_number: str = Field(..., description="Unique serial number for the instruction")
    template_id: int = Field(..., description="The template used to generate this instruction")
    status: str = Field("Instruction Issued", description="Current status of the instruction (e.g., 'Instruction Issued', 'Instruction Delivered', 'Confirmed by Bank', 'Reminder Issued', 'Canceled')")
    instruction_date: datetime = Field(None, description="Date the instruction was issued/generated (defaults to now)")
    delivery_date: Optional[datetime] = Field(None, description="Date the instruction was physically delivered to the bank")
    bank_reply_date: Optional[datetime] = Field(None, description="Date the bank's reply was received")
    details: Optional[Dict[str, Any]] = Field(None, description="JSON object for instruction-specific details")
    generated_content_path: Optional[str] = Field(None, description="Path or URL to the generated instruction document")
    sent_to_bank: bool = Field(False, description="Indicates if this instruction has been marked as sent to the bank")
    is_printed: bool = Field(False, description="True if this instruction letter has been printed by a user")
    maker_user_id: int = Field(..., description="User who initiated this instruction (Maker)")
    checker_user_id: Optional[int] = Field(None, description="User who approved this instruction (Checker)")
    approval_request_id: Optional[int] = Field(None, description="Link to related approval request if Maker-Checker is enabled")
    bank_reply_details: Optional[str] = Field(None, description="Detailed text of the bank's reply or notes on it.")

class LGInstructionCreate(LGInstructionBase):
    instruction_date: Optional[datetime] = None
    # --- CRITICAL CHANGE: Make serial_number optional for creation ---
    serial_number: Optional[str] = Field(None, description="Unique serial number for the instruction (generated automatically if None)")
    # --- NEW: Exclude sequence numbers from input payload as they are generated by the backend ---
    global_seq_per_lg: Any = Field(None, exclude=True)
    type_seq_per_lg: Any = Field(None, exclude=True)
    # --- END CRITICAL CHANGE ---
    notes: Optional[str] = Field(None, description="Additional notes for the instruction.")

class LGInstructionUpdate(BaseModel):
    status: Optional[str] = None
    delivery_date: Optional[datetime] = None
    bank_reply_date: Optional[str] = None # Change type to string
    sent_to_bank: Optional[bool] = None
    checker_user_id: Optional[int] = None

class LGRecordMinimalOut(BaseSchema):
    lg_number: str
    lg_amount: Union[str, Decimal]
    lg_currency_id: int
    beneficiary_corporate_id: int
    lg_sequence_number: int # New: Expose lg_sequence_number
    custody_serial: Optional[str] = None
    issuing_bank_id: int
    lg_type_id: int
    lg_status_id: int
    lg_operational_status_id: Optional[int] = None

    lg_currency: 'CurrencyOut'
    beneficiary_corporate: 'CustomerEntityOut'
    issuing_bank: 'BankOut'
    lg_type: 'LgTypeOut'
    lg_status: 'LgStatusOut'
    lg_operational_status: Optional['LgOperationalStatusOut'] = None
    foreign_bank_name: Optional[str] = None
    advising_status: Optional[str] = None
    communication_bank_id: Optional[int] = None
    communication_bank: Optional['BankOut'] = None

    class Config:
        from_attributes = True

class LGInstructionOut(LGInstructionBase, BaseSchema):
    lg_record_id: int
    lg_record: Optional['LGRecordMinimalOut'] = None
    template: Optional['TemplateOut'] = None
    maker_user: Optional['UserOut'] = None
    checker_user: Optional['UserOut'] = None
    approval_request_id: Optional[int] = None
    approval_request_status: Optional[ApprovalRequestStatusEnum] = None
    documents: List['LGDocumentOut'] = []
    # Expose new sequence numbers for potential UI display or debugging
    global_seq_per_lg: int # NEW field
    type_seq_per_lg: int # NEW field
    has_reminder_sent: Optional[bool] = False
    reminder_instruction_id: Optional[int] = None
    reminder_sent_at: Optional[datetime] = None

class LGRecordOut(LGRecordBase, BaseSchema):
    customer_id: int
    lg_period_months: int
    lg_amount: Optional[str] = None
    lg_sequence_number: int # New: Expose lg_sequence_number
    custody_serial: Optional[str] = None
    beneficiary_corporate: 'CustomerEntityOut'
    lg_category: Optional['LGCategoryOut'] = []
    lg_currency: 'CurrencyOut'
    lg_payable_currency: Optional['CurrencyOut'] = None
    lg_type: 'LgTypeOut'
    lg_status: 'LgStatusOut'
    lg_operational_status: Optional['LgOperationalStatusOut'] = None
    issuing_bank: 'BankOut'
    issuing_method: 'IssuingMethodOut'
    applicable_rule: 'RuleOut'
    internal_owner_contact: 'InternalOwnerContactOut'
    # NEW FIELDS for Foreign Banks
    foreign_bank_name: Optional[str] = None
    foreign_bank_country: Optional[str] = None
    foreign_bank_address: Optional[str] = None
    foreign_bank_swift_code: Optional[str] = None
    # NEW FIELDS for Advising/Confirming Banks
    advising_status: Optional[str] = None
    communication_bank_id: Optional[int] = None
    communication_bank: Optional['BankOut'] = None
    lg_category: 'LGCategoryOut'
    documents: List['LGDocumentOut'] = []
    instructions: List['LGInstructionOut'] = []

class LGRecordToggleAutoRenewalRequest(BaseModel):
    auto_renewal: bool = Field(..., description="The new auto_renewal status (True/False).")
    reason: Optional[str] = Field(None, description="Reason for toggling auto-renewal.")

class ApprovalRequestOut(BaseModel): # Inherits from BaseModel for base fields
    id: int
    created_at: datetime
    updated_at: Optional[datetime] = None

    entity_type: str
    entity_id: Optional[int]
    action_type: str
    status: ApprovalRequestStatusEnum
    maker_user_id: int
    checker_user_id: Optional[int]
    request_details: Optional[Dict[str, Any]]
    lg_record_snapshot: Optional[Dict[str, Any]]
    customer_id: int
    reason: Optional[str]
    withdrawn_at: Optional[datetime]
    internal_owner_contact_id: Optional[int]
    related_instruction_id: Optional[int]

    lg_record: Optional[LGRecordOut] = None
    maker_user: Optional[UserOut] = None
    checker_user: Optional[UserOut] = None
    internal_owner_contact: Optional[InternalOwnerContactOut] = None
    related_instruction: Optional['LGInstructionOut'] = None

    class Config:
        from_attributes = True

class LGLifecycleEventOut(BaseModel):
    id: int
    timestamp: datetime
    action_type: str
    user_email: Optional[EmailStr] = None
    entity_type: Optional[str] = None
    entity_id: Optional[int] = None
    details: Dict[str, Any]

    class Config:
        from_attributes = True

class CustomerEmailSettingBase(BaseModel):
    smtp_host: str = Field(..., description="SMTP server host (e.g., smtp.sendgrid.net)")
    smtp_port: int = Field(..., gt=0, description="SMTP server port (e.g., 587 or 465)")
    smtp_username: str = Field(..., description="SMTP authentication username")
    smtp_password: str = Field(..., description="SMTP password (will be encrypted)")
    sender_email: EmailStr = Field(..., description="Email address to use as the sender (e.g., no-reply@customer.com)")
    sender_display_name: Optional[str] = Field(None, description="Optional display name for the sender (e.g., 'Customer Name Treasury')")
    is_active: bool = Field(True, description="Whether these custom settings are active (False means fallback to global)")

    # IMAP (Inbound) fields
    imap_host: Optional[str] = Field(None, description="IMAP server host (e.g., imap.mail.yahoo.com)")
    imap_port: Optional[int] = Field(993, gt=0, description="IMAP server port (e.g., 993)")
    imap_username: Optional[str] = Field(None, description="IMAP authentication username")
    imap_password: Optional[str] = Field(None, description="IMAP password (will be encrypted)")
    imap_use_ssl: bool = Field(True, description="Whether to use SSL for IMAP")
    imap_inbox_folder: Optional[str] = Field("INBOX", description="Folder to poll")
    imap_processed_folder: Optional[str] = Field("Processed", description="Folder for processed emails")
    imap_is_active: bool = Field(False, description="Whether inbound polling is active")
    allow_fallback_on_unreachable: Optional[bool] = Field(True, description="Allow saving even if host is unreachable/times out from cloud; automatic fallback will be used")

class CustomerEmailSettingCreate(CustomerEmailSettingBase):
    pass

class CustomerEmailSettingUpdate(BaseModel):
    smtp_host: Optional[str] = Field(None, description="SMTP server host")
    smtp_port: Optional[int] = Field(None, gt=0, description="SMTP server port")
    smtp_username: Optional[str] = Field(None, description="SMTP authentication username")
    smtp_password: Optional[str] = Field(None, description="New SMTP password (will be encrypted if provided)")
    sender_email: Optional[EmailStr] = Field(None, description="Email address to use as the sender")
    sender_display_name: Optional[str] = Field(None, description="Optional display name for the sender")
    is_active: Optional[bool] = Field(None, description="Whether these custom settings are active")

    # IMAP (Inbound) updates
    imap_host: Optional[str] = Field(None, description="IMAP server host")
    imap_port: Optional[int] = Field(None, gt=0, description="IMAP server port")
    imap_username: Optional[str] = Field(None, description="IMAP authentication username")
    imap_password: Optional[str] = Field(None, description="New IMAP password (will be encrypted if provided)")
    imap_use_ssl: Optional[bool] = Field(None, description="Whether to use SSL for IMAP")
    imap_inbox_folder: Optional[str] = Field(None, description="Folder to poll")
    imap_processed_folder: Optional[str] = Field(None, description="Folder for processed emails")
    imap_is_active: Optional[bool] = Field(None, description="Whether inbound polling is active")
    allow_fallback_on_unreachable: Optional[bool] = Field(True, description="Allow saving even if host is unreachable/times out from cloud; automatic fallback will be used")

class CustomerEmailSettingOut(BaseSchema):
    customer_id: int
    smtp_host: str
    smtp_port: int
    smtp_username: str
    sender_email: EmailStr
    sender_display_name: Optional[str] = None
    is_active: bool
    imap_host: Optional[str] = None
    imap_port: Optional[int] = None
    imap_username: Optional[str] = None
    imap_use_ssl: Optional[bool] = True
    imap_inbox_folder: Optional[str] = "INBOX"
    imap_processed_folder: Optional[str] = "Processed"
    imap_is_active: Optional[bool] = False

class InternalOwnerChangeScope(str, Enum):
    SINGLE_LG = "single_lg"
    ALL_BY_OLD_OWNER = "all_by_old_owner"

class InternalOwnerContactUpdateDetails(BaseModel):
    email: Optional[EmailStr] = Field(None, description="New email of the internal owner contact person")
    phone_number: Optional[str] = Field(None, description="New phone number of the internal owner")
    internal_id: Optional[str] = Field(None, max_length=10, description="Optional internal ID for the owner")
    manager_email: Optional[EmailStr] = Field(None, description="New manager's email of the internal owner")

class LGRecordChangeOwner(BaseModel):
    change_scope: InternalOwnerChangeScope = Field(..., description="Scope of the change: 'single_lg' or 'all_by_old_owner'.")
    
    lg_record_id: Optional[int] = Field(None, description="ID of the specific LG record to change owner for (required for 'single_lg' scope).")

    old_internal_owner_contact_id: Optional[int] = Field(None, description="ID of the current internal owner contact whose LGs will be reassigned (required for 'all_by_old_owner' scope).")

    new_internal_owner_contact_id: Optional[int] = Field(None, description="ID of an *existing* internal owner contact to assign to (mutually exclusive with new_internal_owner_contact_details).")
    new_internal_owner_contact_details: Optional[InternalOwnerContactCreate] = Field(None, description="Details to create a *new* internal owner contact and assign to (mutually exclusive with new_internal_owner_contact_id).")
    
    reason: Optional[str] = Field(None, description="Reason for changing the LG owner(s).")

    @model_validator(mode='after')
    def validate_change_scope_fields(self):
        if self.change_scope == InternalOwnerChangeScope.SINGLE_LG:
            if self.lg_record_id is None:
                raise ValueError("lg_record_id is required for 'single_lg' change scope.")
            if self.old_internal_owner_contact_id is not None:
                raise ValueError("old_internal_owner_contact_id should not be provided for 'single_lg' change scope.")
        elif self.change_scope == InternalOwnerChangeScope.ALL_BY_OLD_OWNER:
            if self.old_internal_owner_contact_id is None:
                raise ValueError("old_internal_owner_contact_id is required for 'all_by_old_owner' change scope.")
            if self.lg_record_id is not None:
                raise ValueError("lg_record_id should not be provided for 'all_by_old_owner' change scope.")
        
        if (self.new_internal_owner_contact_id is None and self.new_internal_owner_contact_details is None) or \
           (self.new_internal_owner_contact_id is not None and self.new_internal_owner_contact_details is not None):
            raise ValueError("Exactly one of 'new_internal_owner_contact_id' or 'new_internal_owner_contact_details' must be provided.")
        
        return self

class LGCategoryChangeScope(str, Enum):
    SINGLE = "single"
    MULTIPLE = "multiple"
    ALL = "all"

class LGRecordChangeCategory(BaseModel):
    change_scope: LGCategoryChangeScope = Field(..., description="Scope of the change: 'single', 'multiple', or 'all'.")
    lg_record_id: Optional[int] = Field(None, description="ID of the specific LG record (required for 'single' scope).")
    lg_record_ids: Optional[List[int]] = Field(None, description="List of LG record IDs (required for 'multiple' scope).")
    source_category_id: Optional[int] = Field(None, description="Optional source category ID to filter LGs when change_scope is 'all'.")
    new_lg_category_id: int = Field(..., description="ID of the target LG category.")
    extra_field_value: Optional[str] = Field(None, description="Optional uniform value for the target category's extra field.")
    per_lg_extra_field_values: Optional[Dict[str, str]] = Field(None, description="Optional map of LG record ID (as string) to extra field value.")
    carry_over_old_extra_field: bool = Field(False, description="Whether to carry over the previous category's extra field value if target has an extra field.")
    reason: Optional[str] = Field(None, description="Optional reason for changing the LG category.")

    @model_validator(mode='after')
    def validate_change_scope_fields(self):
        if self.change_scope == LGCategoryChangeScope.SINGLE:
            if self.lg_record_id is None:
                raise ValueError("lg_record_id is required for 'single' change scope.")
        elif self.change_scope == LGCategoryChangeScope.MULTIPLE:
            if not self.lg_record_ids or len(self.lg_record_ids) == 0:
                raise ValueError("lg_record_ids must be a non-empty list for 'multiple' change scope.")
        return self

class LGInstructionRecordDelivery(BaseModel):
    delivery_date: date = Field(..., description="The date the instruction was physically delivered to the bank.")
    delivery_document_file: Optional[LGDocumentCreate] = Field(None, description="Optional metadata for the document proving delivery.")

    @model_validator(mode='after')
    def validate_delivery_date(self):
        if self.delivery_date > date.today():
            raise ValueError("Delivery date cannot be in the future.")
        return self

class LGInstructionRecordBankReply(BaseModel):
    bank_reply_date: date = Field(..., description="The date the bank's reply was received.")
    reply_details: Optional[str] = Field(None, description="Details or notes from the bank's reply.")
    bank_reply_document_file: Optional[LGDocumentCreate] = Field(None, description="Optional metadata for the document proving the bank's reply.")

    @model_validator(mode='after')
    def validate_bank_reply_date(self):
        if self.bank_reply_date > date.today():
            raise ValueError("Bank reply date cannot be in the future.")
        return self

class AutoRenewalBatchItemOut(BaseModel):
    lg_record_id: int
    lg_number: str
    beneficiary_name: Optional[str] = None
    bank_name: Optional[str] = None
    amount: Optional[float] = None
    currency_code: Optional[str] = None
    old_expiry_date: Optional[str] = None
    new_expiry_date: Optional[str] = None
    instruction_id: Optional[int] = None
    instruction_serial: Optional[str] = None
    instruction_status: Optional[str] = None
    delivery_date: Optional[datetime] = None
    bank_reply_date: Optional[datetime] = None
    is_printed: Optional[bool] = False

class AutoRenewalBatchOut(BaseModel):
    batch_id: str
    audit_log_id: Optional[int] = None
    created_at: datetime
    triggered_by_email: Optional[str] = None
    renewed_count: int
    items: List[AutoRenewalBatchItemOut] = []

class BulkReprintInstructionsIn(BaseModel):
    instruction_ids: List[int] = Field(..., description="List of LGInstruction IDs to merge and reprint as a single PDF.")
    pad_for_duplex: bool = False

class BulkPrintItemIn(BaseModel):
    source: Literal["custody", "custody_discrepancy", "issuance_maintenance"]
    id: int

class BulkPrintRequestIn(BaseModel):
    items: List[BulkPrintItemIn] = Field(..., min_length=1)
    pad_for_duplex: bool = False

class BulkPrintBatchItemOut(BaseModel):
    source: str
    id: int
    lg_record_id: Optional[int] = None
    lg_number: str
    entity_name: Optional[str] = None
    bank_name: Optional[str] = None
    beneficiary_name: Optional[str] = None
    action_type: str
    serial_number: Optional[str] = None
    amount: Optional[float] = None
    currency_code: Optional[str] = None
    instruction_status: Optional[str] = None
    delivery_date: Optional[datetime] = None
    bank_reply_date: Optional[datetime] = None

class BulkPrintRunSummaryOut(BaseModel):
    printed_count: int
    message: str
    combined_pdf_base64: str
    batch_id: str
    pad_for_duplex: bool = False
    printed_items: List[BulkPrintBatchItemOut] = []

class BulkPrintBatchOut(BaseModel):
    batch_id: str
    audit_log_id: Optional[int] = None
    created_at: datetime
    triggered_by_email: Optional[str] = None
    printed_count: int
    pad_for_duplex: bool = False
    items: List[BulkPrintBatchItemOut] = []

class AutoRenewalRunSummaryOut(BaseModel):
    renewed_count: int
    message: str
    combined_pdf_base64: Optional[str] = None
    batch_id: Optional[str] = None
    renewed_items: Optional[List[AutoRenewalBatchItemOut]] = None
    failed_count: int = 0
    failed_items: List[Dict[str, Any]] = []

class LGAutoRenewalItemIn(BaseModel):
    lg_record_id: int = Field(..., description="The ID of the LG record to renew.")
    new_expiry_date: date = Field(..., description="The new custom expiry date for the LG extension.")

class RunAutoRenewalRequestIn(BaseModel):
    renewals: Optional[List[LGAutoRenewalItemIn]] = Field(None, description="Optional list of specific LG renewals with custom dates. If omitted, runs default automatic renewal.")
    pad_for_duplex: bool = False

class AutoRenewalCandidateOut(BaseModel):
    id: int
    lg_number: str
    beneficiary_name: Optional[str] = None
    bank_name: Optional[str] = None
    amount: Optional[Decimal] = None
    currency_code: Optional[str] = None
    current_expiry_date: date
    lg_period_months: int
    suggested_new_expiry_date: date
    days_to_expiry: int
    auto_renewal: bool
    is_forced: bool
    can_deselect: bool
    tier_label: str
    forced_reason: Optional[str] = None

class AutoRenewalPreviewOut(BaseModel):
    candidates: List[AutoRenewalCandidateOut]
    total_candidates: int
    forced_count: int
    proactive_count: int
    auto_renewal_days_threshold: int
    forced_renew_days_threshold: int

# New Schemas for Reporting Module
class ReportFilterBase(BaseModel):
    as_of_date: Optional[date] = Field(None, description="Report data as of this specific date.")
    from_date: Optional[date] = Field(None, description="Start date for data filtering (inclusive).")
    to_date: Optional[date] = Field(None, description="End date for data filtering (inclusive).")
    customer_id: Optional[int] = Field(None, description="Filter by specific customer ID (System Owner only).")
    entity_id: Optional[int] = Field(None, description="Filter by specific customer entity ID.")
    lg_category_id: Optional[int] = Field(None, description="Filter by specific LG category ID.")
    issuing_bank_id: Optional[int] = Field(None, description="Filter by specific issuing bank ID.")
    lg_type_id: Optional[int] = Field(None, description="Filter by specific LG type ID.")
    lg_status_id: Optional[int] = Field(None, description="Filter by specific LG status ID.")
    internal_owner_contact_id: Optional[int] = Field(None, description="Filter by specific internal owner contact ID.")
    user_id: Optional[int] = Field(None, description="Filter by specific user ID (for user activity report).")

    @model_validator(mode='after')
    def validate_date_filters(self):
        if self.from_date and self.to_date and self.from_date > self.to_date:
            raise ValueError("From Date cannot be after To Date.")
        if self.as_of_date and (self.from_date or self.to_date):
            raise ValueError("Cannot use 'As of Date' with 'From Date' or 'To Date'. Choose one date filtering method.")
        return self


# --- Shared Properties ---
class SystemNotificationBase(BaseModel):
    content: str = Field(..., description="The plain text message of the notification.")
    link: Optional[str] = Field(None, description="Optional URL to attach to the message.")
    start_date: datetime = Field(..., description="The date and time the notification becomes active.")
    end_date: datetime = Field(..., description="The date and time the notification expires.")
    is_active: bool = Field(True, description="Whether the notification is currently active or disabled.")
    
    # Targeting
    target_customer_ids: Optional[List[int]] = Field(None, description="List of customer IDs.")
    target_user_ids: Optional[List[int]] = Field(None, description="List of user IDs.")
    target_roles: Optional[List[str]] = Field(None, description="List of user roles.")
    
    # Display & Animation
    animation_type: Optional[str] = Field("fade", description="CSS animation class.")
    display_frequency: str = Field("once", description="Frequency of display.")
    max_display_count: Optional[int] = Field(None, description="Max times to display.")
    
    notification_type: Optional[str] = Field("system_info", description="Type of notification (system_info, critical, cbe, etc.)")
    is_popup: bool = Field(False, description="If True, shows as a blocking modal instead of a banner.")
    popup_action_label: Optional[str] = Field(None, description="Label for the acknowledgment button (e.g., 'I Agree').")
    image_url: Optional[str] = Field(None, description="GCS URI or URL for the notification image.")

# --- Create Schema ---
class SystemNotificationCreate(SystemNotificationBase):
    pass

# --- Update Schema ---
class SystemNotificationUpdate(BaseModel):
    # explicitly list ALL fields as Optional so partial updates work reliably
    content: Optional[str] = None
    link: Optional[str] = None
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    is_active: Optional[bool] = None
    target_customer_ids: Optional[List[int]] = None
    target_user_ids: Optional[List[int]] = None
    target_roles: Optional[List[str]] = None
    animation_type: Optional[str] = None
    display_frequency: Optional[str] = None
    max_display_count: Optional[int] = None
    notification_type: Optional[str] = None
    is_popup: Optional[bool] = None
    popup_action_label: Optional[str] = None
    image_url: Optional[str] = None

# --- Output Schema (Response) ---
class SystemNotificationOut(SystemNotificationBase):
    id: int
    created_at: datetime
    updated_at: Optional[datetime] = None
    created_by_user_id: Optional[int] = None
    is_deleted: bool = False
    created_by_user_name: Optional[str] = None
    created_by_user_email: Optional[str] = None
    target_customer_names: Optional[List[str]] = None
    target_user_emails: Optional[List[str]] = None

    class Config:
        from_attributes = True

class SystemNotificationViewLogOut(BaseModel):
    id: int
    user_id: int
    notification_id: int
    view_count: int
    last_viewed_at: datetime
    user_email: Optional[str] = None

    class Config:
        from_attributes = True

class SystemNotificationAnalyticsOut(BaseModel):
    notification_id: int
    total_views: int
    unique_viewers: int
    logs: List[SystemNotificationViewLogOut]

# --- View Log Schemas (Keep as is) ---
class SystemNotificationViewLogBase(BaseModel):
    user_id: int
    notification_id: int
    view_count: int = Field(1)

class SystemNotificationViewLogOut(SystemNotificationViewLogBase):
    id: int
    class Config:
        from_attributes = True

# --- NEW: Request a demo ---
class DemoRequestCreate(BaseModel):
    name: str = Field(..., description="Name of the person requesting the demo.")
    company: str = Field(..., description="Company name of the requester.")
    email: EmailStr = Field(..., description="Email address of the requester.")
    phone: str = Field(..., description="Phone number of the requester.")
    message: Optional[str] = Field(None, description="Optional notes from the requester.")
    website_url: Optional[str] = Field(None, description="Perimeter anti-bot honeypot trap")

# --- NEW: Report Schemas (MINIMALIST) ---
class ReportDataOut(BaseModel):
    name: str
    value: Union[str, float, int, Decimal]

class AvgDeliveryDaysReportOut(BaseModel):
    customer_avg: Optional[float] = None
    overall_avg: Optional[float] = None

class AvgDaysToActionEventOut(BaseModel):
    customer_avg: Optional[float] = None
    overall_avg: Optional[float] = None
    
class AvgDaysToActionEventReportOut(BaseModel):
    customer_avg: Optional[int]
    overall_avg: Optional[int]

class LgTypeMixDataItemOut(BaseModel):
    name: str
    value: int

class LgTypeMixReportDataOut(BaseModel):
    customer_lg_type_mix: List[LgTypeMixDataItemOut]
    global_lg_type_mix: List[LgTypeMixDataItemOut]

class LgTypeMixReportOut(BaseModel):
    report_date: date
    data: LgTypeMixReportDataOut

class AvgBankProcessingTimeReportOut(BaseModel):
    report_date: date
    data: List[ReportDataOut]

class BankMarketShareItemOut(BaseModel):
    name: str
    value: int

class BankMarketShareDataOut(BaseModel):
    customer_market_share: List[BankMarketShareItemOut]
    global_market_share: List[BankMarketShareItemOut]

class BankMarketShareReportOut(BaseModel):
    report_date: date
    data: BankMarketShareDataOut

class SystemUsageOverviewReportItemOut(BaseModel):
    total_customers: int
    total_lgs_managed: int
    total_users: int
    total_instructions_issued: int
    total_emails_sent: int

class SystemUsageOverviewReportOut(BaseModel):
    report_date: date
    data: SystemUsageOverviewReportItemOut

class CustomerLGPerformanceReportItemOut(BaseModel):
    lgs_by_status: Dict[str, int]
    instructions_by_type: Dict[str, int]
    total_value_of_active_lgs: Dict[str, Decimal]
    users_with_action_counts: Dict[str, int]

class CustomerLGPerformanceReportOut(BaseModel):
    report_date: date
    data: CustomerLGPerformanceReportItemOut

class DashboardExpiryItem(BaseModel):
    lg_number: str
    bank_name: str
    expiry_date: date
    days_remaining: int

# 2. Update the existing Item class to include the new fields
class MyLGDashboardReportItemOut(BaseModel):
    # --- Existing Fields (Do not remove) ---
    my_lgs_count: int
    lgs_near_expiry_count: int
    undelivered_instructions_count: int
    recent_actions: List[str]
    
    # --- NEW ADDITIONS (Safe to add) ---
    safety_score: int = 100
    risk_status: str = "Stable"
    risk_color: str = "green"
    upcoming_expiries: List[DashboardExpiryItem] = []

class MyLGDashboardReportOut(BaseModel):
    report_date: date
    data: MyLGDashboardReportItemOut


# =====================================================================================
# NEW SCHEMAS FOR LEGAL ARTIFACTS
# =====================================================================================

class LegalArtifactBase(BaseModel):
    artifact_type: LegalArtifactType = Field(..., description="Type of legal artifact, e.g., 'privacy_policy' or 'terms_and_conditions'.")
    version: float = Field(..., ge=0.1, description="Version number of the legal artifact.")
    content: str = Field(..., description="The full content of the legal artifact.")
    url: Optional[str] = Field(None, description="External URL where the artifact can be viewed.")

class LegalArtifactCreate(LegalArtifactBase):
    pass

class LegalArtifactUpdate(BaseModel):
    version: Optional[float] = Field(None, ge=0.1)
    content: Optional[str] = None
    url: Optional[str] = None

class LegalArtifactOut(LegalArtifactBase, BaseSchema):
    pass

# ADD THIS NEW CLASS
class LegalArtifactVersionsOut(BaseModel):
    """
    Schema for the response from the public endpoint that provides
    the latest versions of legal policies.
    """
    tc_version: float
    pp_version: float

class UserLegalAcceptanceRequest(BaseModel):
    tc_version: float = Field(..., description="The version of the Terms and Conditions the user is accepting.")
    pp_version: float = Field(..., description="The version of the Privacy Policy the user is accepting.")
    ip_address: Optional[str] = Field(None, description="IP address of the user at the time of acceptance.")
    
    @model_validator(mode='after')
    def validate_versions(self):
        if self.tc_version <= 0:
            raise ValueError("T&C version must be greater than 0.")
        if self.pp_version <= 0:
            raise ValueError("Privacy Policy version must be greater than 0.")
        return self

class UserLegalAcceptanceOut(BaseModel):
    accepted_at: datetime
    ip_address: Optional[str] = None
    artifact: LegalArtifactOut

    class Config:
        from_attributes = True

class LGLifecycleHistoryReportItem(BaseModel):

# CRITICAL FIX: Ensure LG ID is present for potential frontend merging
    lg_record_id: int 
    lg_number: str
    beneficiary_name: Optional[str] = None
    issuing_bank_name: Optional[str] = None
    user_email: Optional[str] = None
    action_type: str
    timestamp: datetime
    details: Optional[Dict[str, Any]] = None
    
    # NEW FIELDS ADDED TO EXPOSE LG RECORD DATA
    issuer_name: Optional[str] = None
    lg_amount: Optional[str] = None
    lg_currency: Optional[str] = None
    lg_type_name: Optional[str] = None
    lg_category_name: Optional[str] = None
    internal_owner_email: Optional[EmailStr] = None
    issuance_date: Optional[date] = None

    # The 'details' field remains, but we will use the following fields to store extracted data:
    instruction_serial: Optional[str] = None # Maps to Instruction Serial
    delivery_date: Optional[date] = None      # Maps to Delivery Date
    bank_reply_date: Optional[date] = None    # Maps to Bank Reply Date

    old_expiry_date: Optional[date] = None    # Maps to Old Expiry Date
    new_expiry_date: Optional[date] = None    # Maps to New Expiry Date
    
    old_amount: Optional[str] = None        # Changed from float to str
    new_amount: Optional[str] = None        # Changed from float to str
    
    # amount_change can remain float if you want, or be str to be safe. 
    # Usually, '0E-10' happens on the main amount fields.
    amount_change: Optional[float] = None    
    # We will use this to populate the Summary Description field in the final export (not strictly needed in Pydantic, but helpful for structure)
    summary_description: Optional[str] = None # Maps to Summary Description 

    @field_validator('lg_amount', 'old_amount', 'new_amount', mode='before', check_fields=False)
    @classmethod
    def format_amounts(cls, v):
        if v is None:
            return None
        # SURGICAL FIX: Convert directly to string to preserve DB precision. 
        # Do NOT cast to float.
        return str(v)

# =====================================================================================
# REBUILD MODELS WITH NEW RELATIONSHIPS
# =====================================================================================

LGRecordMinimalOut.model_rebuild()
ApprovalRequestOut.model_rebuild()
LGRecordOut.model_rebuild()
LGInstructionOut.model_rebuild()


# =====================================================================================
# NEW: TREASURY OPS HEALTH REPORT SCHEMAS
# =====================================================================================

class OpsHealthFlowOut(BaseModel):
    new_issuances_count: int
    extensions_delivered_count: int
    amendments_count: int
    reductions_count: int   
    releases_count: int     
    activations_count: int
    liquidations_count: int
    reminders_count: int    # <--- ADD THIS LINE
    net_activity_score: int 
    total_activity_count: int

class OpsHealthPipelineOut(BaseModel):
    internal_backlog_count: int = Field(..., description="Instructions created but not yet sent to bank")
    bank_backlog_count: int = Field(..., description="Instructions at the bank waiting for reply")
    
    internal_backlog_total: int = Field(0, description="Total backlog of internal instructions")
    bank_backlog_total: int = Field(0, description="Total backlog of bank instructions")
    
    completed_recently_count: int = Field(..., description="Instructions completed in this period")

class RiskAlertItem(BaseModel):
    id: int
    reference_number: str
    date_trigger: date
    days_remaining: int
    details: Optional[str] = None

class OpsHealthRiskOut(BaseModel):
    # Critical: Expiry <= 7 days
    expiry_critical_list: List[RiskAlertItem]
    # Warning: Expiry <= 30 days
    expiry_warning_count: int
    # Stalled: Internal team hasn't sent instruction > 3 days
    stalled_internal_list: List[RiskAlertItem]
    # Ghosting: Bank hasn't replied > 10 days
    bank_ghosting_list: List[RiskAlertItem]

class OpsHealthEfficiencyOut(BaseModel):
    # Current Period (Speedometer)
    avg_internal_days: float = Field(0.0, description="Avg time to draft & deliver (selected period)")
    avg_bank_days: float = Field(0.0, description="Avg time for bank to reply (selected period)")
    avg_approval_days: float = Field(0.0, description="Avg time for internal approval/checker (selected period)")
    
    # Lifetime Comparison (Trend/Indicator)
    lifetime_internal_days: float = Field(0.0, description="Historical avg for internal processing")
    lifetime_bank_days: float = Field(0.0, description="Historical avg for bank processing")
    lifetime_approval_days: float = Field(0.0, description="Historical avg for internal approval")
    
    # Trend Score
    internal_change_pct: float = Field(0.0, description="Percentage change vs lifetime average")

    class Config:
        from_attributes = True

class AiUsageSummary(BaseModel):
    user_id: int  # Changed from str to int to match database input: 5
    customer_id: Optional[int]
    request_count: int
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int

    class Config:
        from_attributes = True

class OpsHealthReportOut(BaseModel):
    report_date: date
    period_start: date
    period_end: date
    flow: OpsHealthFlowOut
    history: List[dict]
    status_distribution: Dict[str, int]
    pipeline: OpsHealthPipelineOut
    risks: OpsHealthRiskOut
    efficiency: OpsHealthEfficiencyOut
    ai_usage: List[AiUsageSummary]

class RenewRequest(BaseModel):
    new_subscription_end_date: Optional[datetime] = None

# --- Matrix Level Schemas ---
class ApprovalMatrixLevelBase(BaseModel):
    level_order: int
    approver_id: int

class ApprovalMatrixLevelCreate(ApprovalMatrixLevelBase):
    pass

class ApprovalMatrixLevel(ApprovalMatrixLevelBase):
    id: int
    model_config = ConfigDict(from_attributes=True) # Pydantic V2 style

# --- Matrix Schemas ---
class ApprovalMatrixBase(BaseModel):
    name: str
    module: str = "CUSTODY"
    action_type: Optional[str] = None
    entity_id: Optional[int] = None
    priority: int = 0
    is_active: bool = True
    conditions_json: Optional[Dict[str, Any]] = None

class ApprovalMatrixCreate(ApprovalMatrixBase):
    customer_id: int
    levels: List[ApprovalMatrixLevelCreate]

class ApprovalMatrix(ApprovalMatrixBase):
    id: int
    customer_id: int
    levels: List[ApprovalMatrixLevel]
    model_config = ConfigDict(from_attributes=True) # Pydantic V2 style

# --- NEW: Organization & Teams Schemas ---

class DepartmentBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the department")
    manager_id: Optional[int] = Field(None, description="User ID of the department manager")

class DepartmentCreate(DepartmentBase):
    pass

class DepartmentUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    manager_id: Optional[int] = None

class DepartmentOut(DepartmentBase, BaseSchema):
    customer_id: int
    manager_email: Optional[str] = None # Helpful for UI display

    class Config:
        from_attributes = True

class ApprovalGroupBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="Name of the custom approval group")

class ApprovalGroupCreate(ApprovalGroupBase):
    user_ids: List[int] = Field(default_factory=list, description="List of User IDs to include in this group")

class ApprovalGroupUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    user_ids: Optional[List[int]] = Field(None, description="List of User IDs to include in this group")

class ApprovalGroupOut(ApprovalGroupBase, BaseSchema):
    customer_id: int
    users: List[UserOut] = [] # Full user objects for the UI dual-listbox

    class Config:
        from_attributes = True

# app/schemas/all_schemas.py

class AIUsageLogBase(BaseModel):
    doc_name: Optional[str] = None
    model_name: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    ocr_characters: int
    total_pages: int

class AIUsageLogOut(AIUsageLogBase, BaseSchema):
    customer_id: int
    user_id: int

    class Config:
        from_attributes = True