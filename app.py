"""
TailorBooking: Cloud-Based Tailoring Appointment, Order Management,
and Delivery Scheduling System Using Flask and AWS.

Single-file Flask backend integrated with:
- Amazon DynamoDB (Users, Measurements, Orders, Feedback)
- Amazon SNS (Automated sanitized booking/status notifications)
- AWS IAM Instance Profile (via Boto3 default credential chain on EC2)
- Werkzeug (Password hashing & WSGI support for Gunicorn)
"""

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hmac
import logging
import os
import re
import secrets
from functools import wraps
from typing import Any, Dict, List, Optional, Tuple
import uuid

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
import click
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load .env when running locally (on EC2, systemd loads EnvironmentFile).
load_dotenv()

# ---------------------------------------------------------------------------
# Logging Configuration (stdout for systemd / journald)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("tailorbooking")

# ---------------------------------------------------------------------------
# Flask Application & Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)

_secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    logger.warning(
        "FLASK_SECRET_KEY is not set; generating an ephemeral key for this process. "
        "Set FLASK_SECRET_KEY in your environment for persistent sessions."
    )
    _secret_key = secrets.token_hex(32)

app.config["SECRET_KEY"] = _secret_key
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "false").strip().lower() == "true"
)
app.config["PERMANENT_SESSION_LIFETIME"] = 3600 * 4  # 4 hours

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "TailorBooking_Users").strip()
MEASUREMENTS_TABLE_NAME = os.environ.get(
    "DYNAMODB_MEASUREMENTS_TABLE", "TailorBooking_Measurements"
).strip()
ORDERS_TABLE_NAME = os.environ.get(
    "DYNAMODB_ORDERS_TABLE", "TailorBooking_Orders"
).strip()
FEEDBACK_TABLE_NAME = os.environ.get(
    "DYNAMODB_FEEDBACK_TABLE", "TailorBooking_Feedback"
).strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
STORAGE_BACKEND = os.environ.get("STORAGE_BACKEND", "auto").strip().lower()
LOCAL_DB_PATH = os.environ.get(
    "LOCAL_DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "local_db.json"),
).strip()

# Domain constants
EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
SERVICE_TYPES = [
    "Custom Stitching",
    "Alteration",
    "Bridal & Formal",
    "Express Repair",
]
TIME_SLOTS = [
    "09:00-10:00",
    "10:00-11:00",
    "11:00-12:00",
    "14:00-15:00",
    "15:00-16:00",
    "16:00-17:00",
]
ORDER_STATUSES = [
    "Pending",
    "Assigned",
    "In Progress",
    "Ready for Pickup",
    "Out for Delivery",
    "Completed",
    "Cancelled",
]
TAILOR_TRANSITIONS: Dict[str, List[str]] = {
    "Assigned": ["In Progress"],
    "In Progress": ["Ready for Pickup"],
    "Ready for Pickup": ["Out for Delivery", "Completed"],
    "Out for Delivery": ["Completed"],
}
ESCALATION_STATUSES = ["Open", "In Review", "Resolved"]

# ---------------------------------------------------------------------------
# Lazy AWS Client Helpers (uses EC2 IAM Instance Profile automatically)
# ---------------------------------------------------------------------------
_dynamodb_resource = None
_dynamodb_client = None
_sns_client = None
_use_local_mode: Optional[bool] = None


def is_local_storage_mode() -> bool:
    global _use_local_mode
    if _use_local_mode is not None:
        return _use_local_mode

    if STORAGE_BACKEND == "local":
        _use_local_mode = True
    elif STORAGE_BACKEND == "aws":
        _use_local_mode = False
    else:
        creds = boto3.Session(region_name=AWS_REGION).get_credentials()
        _use_local_mode = creds is None

    if _use_local_mode:
        logger.warning(
            "Running in local JSON storage mode (%s) because AWS credentials are not configured.",
            LOCAL_DB_PATH,
        )
    return _use_local_mode


def get_dynamodb_resource():
    global _dynamodb_resource
    if _dynamodb_resource is None:
        if is_local_storage_mode():
            from local_aws_mock import LocalDynamoDBResource

            _dynamodb_resource = LocalDynamoDBResource(
                LOCAL_DB_PATH,
                {
                    USERS_TABLE_NAME: ("user_id",),
                    MEASUREMENTS_TABLE_NAME: ("customer_id", "measurement_id"),
                    ORDERS_TABLE_NAME: ("order_id",),
                    FEEDBACK_TABLE_NAME: ("feedback_id",),
                },
            )
        else:
            _dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
    return _dynamodb_resource


def get_dynamodb_client():
    global _dynamodb_client
    if _dynamodb_client is None:
        if is_local_storage_mode():
            _dynamodb_client = get_dynamodb_resource().meta.client
        else:
            _dynamodb_client = boto3.client("dynamodb", region_name=AWS_REGION)
    return _dynamodb_client


def get_sns_client():
    global _sns_client
    if _sns_client is None:
        if is_local_storage_mode():
            from local_aws_mock import LocalSNSClient

            _sns_client = LocalSNSClient()
        else:
            _sns_client = boto3.client("sns", region_name=AWS_REGION)
    return _sns_client


def get_tables() -> Dict[str, Any]:
    ddb = get_dynamodb_resource()
    return {
        "users": ddb.Table(USERS_TABLE_NAME),
        "measurements": ddb.Table(MEASUREMENTS_TABLE_NAME),
        "orders": ddb.Table(ORDERS_TABLE_NAME),
        "feedback": ddb.Table(FEEDBACK_TABLE_NAME),
    }


# ---------------------------------------------------------------------------
# Utility Helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def parse_positive_decimal(value: str, field_label: str) -> Decimal:
    raw = (value or "").strip()
    if not raw:
        raise ValueError(f"{field_label} is required.")
    try:
        dec = Decimal(raw)
    except (InvalidOperation, ValueError):
        raise ValueError(f"{field_label} must be a valid number.")
    if dec <= Decimal("0") or dec > Decimal("300"):
        raise ValueError(f"{field_label} must be between 0.1 and 300.")
    return dec.quantize(Decimal("0.01"))


def parse_iso_date(value: str, field_label: str) -> date:
    raw = (value or "").strip()
    try:
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError(f"{field_label} must be a valid date (YYYY-MM-DD).")


def paginated_query(table: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    """Execute a DynamoDB query and automatically handle LastEvaluatedKey pagination."""
    items: List[Dict[str, Any]] = []
    response = table.query(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.query(**kwargs)
        items.extend(response.get("Items", []))
    return items


def paginated_scan(table: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    """Execute a DynamoDB scan and automatically handle LastEvaluatedKey pagination."""
    items: List[Dict[str, Any]] = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
    return items


def format_aws_error(exc: Exception) -> str:
    if isinstance(exc, NoCredentialsError):
        return (
            "AWS credentials were not found. Attach the TailorBooking EC2 IAM "
            "Instance Profile or configure local credentials."
        )
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "AWSClientError")
        if code in ("AccessDeniedException", "UnauthorizedOperation", "AuthorizationError"):
            return f"AWS permission denied ({code}). Verify the IAM role policy."
        if code == "ResourceNotFoundException":
            return "Required DynamoDB table or SNS topic was not found in the configured Region."
        if code == "ConditionalCheckFailedException":
            return "The record was modified by another request. Please refresh and try again."
        return f"AWS service error ({code}). Check application logs for details."
    if isinstance(exc, BotoCoreError):
        return "Unable to reach AWS service endpoint. Check network and AWS_REGION settings."
    return "An unexpected service error occurred."


# ---------------------------------------------------------------------------
# Amazon SNS Notification Helper (Privacy-Safe)
# ---------------------------------------------------------------------------
def publish_sns_notification(subject: str, message: str) -> Tuple[bool, Optional[str], str]:
    """
    Publish a sanitized notification to the configured Amazon SNS topic.

    Note: Amazon SNS topics fan out to all confirmed subscribers. To protect privacy,
    never include personal phone numbers, home addresses, or body measurements.
    SNS returning a MessageId indicates acceptance by SNS, not inbox delivery;
    actual email delivery requires confirmed email subscriptions.
    """
    if not SNS_TOPIC_ARN:
        logger.info("SNS_TOPIC_ARN is not configured; skipping SNS publish.")
        return False, None, "Skipped (SNS_TOPIC_ARN not configured)"

    try:
        sns = get_sns_client()
        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
        )
        message_id = response.get("MessageId")
        logger.info("Published notification to SNS. MessageId=%s", message_id)
        return True, message_id, "Published to SNS (requires confirmed subscription)"
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("SNS publish failed: %s", type(exc).__name__)
        return False, None, f"Publish failed: {format_aws_error(exc)}"


# ---------------------------------------------------------------------------
# CSRF Protection & Security Helpers
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals() -> Dict[str, Any]:
    return {
        "csrf_token": get_csrf_token,
        "current_user": {
            "user_id": session.get("user_id"),
            "full_name": session.get("full_name"),
            "email": session.get("email"),
            "role": session.get("role"),
            "approval_status": session.get("approval_status"),
        }
        if session.get("user_id")
        else None,
        "service_types": SERVICE_TYPES,
        "time_slots": TIME_SLOTS,
        "order_statuses": ORDER_STATUSES,
        "escalation_statuses": ESCALATION_STATUSES,
    }


@app.before_request
def enforce_csrf_on_post() -> None:
    if request.method == "POST":
        session_token = session.get("_csrf_token", "")
        form_token = request.form.get("csrf_token", "")
        if not session_token or not form_token or not hmac.compare_digest(session_token, form_token):
            logger.warning("CSRF validation failed on path=%s", request.path)
            abort(400, description="Invalid or expired security token. Please refresh and submit again.")


def login_required(view_fn):
    @wraps(view_fn)
    def wrapped(*args, **kwargs):
        if not session.get("user_id"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login"))
        return view_fn(*args, **kwargs)

    return wrapped


def role_required(*allowed_roles: str):
    def decorator(view_fn):
        @wraps(view_fn)
        def wrapped(*args, **kwargs):
            if not session.get("user_id"):
                flash("Please log in to continue.", "warning")
                return redirect(url_for("login"))
            if session.get("role") not in allowed_roles:
                abort(403, description="You do not have permission to access this page.")
            return view_fn(*args, **kwargs)

        return wrapped

    return decorator


def dashboard_url_for_role(role: Optional[str]) -> str:
    if role == "admin":
        return url_for("admin_dashboard")
    if role == "tailor":
        return url_for("tailor_dashboard")
    if role == "customer":
        return url_for("customer_dashboard")
    return url_for("index")


# ---------------------------------------------------------------------------
# User Lookup & Transactional Registration Helpers
# ---------------------------------------------------------------------------
def find_user_by_email(email: str) -> Optional[Dict[str, Any]]:
    tables = get_tables()
    items = paginated_query(
        tables["users"],
        IndexName="GSI_Email",
        KeyConditionExpression=Key("email").eq(email.lower()),
    )
    for item in items:
        if not str(item.get("user_id", "")).startswith("EMAIL#"):
            return item
    return None


def find_user_by_id(user_id: str) -> Optional[Dict[str, Any]]:
    tables = get_tables()
    resp = tables["users"].get_item(Key={"user_id": user_id})
    return resp.get("Item")


def _is_duplicate_email_tx_error(exc: ClientError) -> bool:
    code = exc.response.get("Error", {}).get("Code", "")
    if code != "TransactionCanceledException":
        return False
    reasons = [r.get("Code") for r in exc.response.get("CancellationReasons", [])]
    return not reasons or "ConditionalCheckFailed" in reasons


def create_user_transactionally(
    full_name: str,
    email: str,
    phone: str,
    password: str,
    role: str,
    approval_status: str,
    specialty: str = "",
    experience_years: int = 0,
) -> Dict[str, Any]:
    """
    Create a user and a unique email lock item atomically using DynamoDB TransactWriteItems.
    Prevents duplicate email registration even under concurrent requests.
    """
    normalized_email = email.strip().lower()
    now_iso = utc_now_iso()
    user_id = generate_id("USR")
    password_hash = generate_password_hash(password, method="pbkdf2:sha256")

    user_item: Dict[str, Any] = {
        "user_id": user_id,
        "email": normalized_email,
        "full_name": full_name.strip(),
        "phone": phone.strip(),
        "password_hash": password_hash,
        "role": role,
        "approval_status": approval_status,
        "specialty": specialty.strip(),
        "experience_years": int(experience_years),
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    email_lock_item: Dict[str, Any] = {
        "user_id": f"EMAIL#{normalized_email}",
        "owner_user_id": user_id,
        "created_at": now_iso,
    }

    ddb_client = get_dynamodb_client()
    serializer = TypeSerializer()
    serialized_lock = {k: serializer.serialize(v) for k, v in email_lock_item.items()}
    serialized_user = {k: serializer.serialize(v) for k, v in user_item.items()}
    ddb_client.transact_write_items(
        TransactItems=[
            {
                "Put": {
                    "TableName": USERS_TABLE_NAME,
                    "Item": serialized_lock,
                    "ConditionExpression": "attribute_not_exists(user_id)",
                }
            },
            {
                "Put": {
                    "TableName": USERS_TABLE_NAME,
                    "Item": serialized_user,
                    "ConditionExpression": "attribute_not_exists(user_id)",
                }
            },
        ]
    )
    return user_item


def list_users_by_role(role: str) -> List[Dict[str, Any]]:
    tables = get_tables()
    items = paginated_query(
        tables["users"],
        IndexName="GSI_Role",
        KeyConditionExpression=Key("role").eq(role),
        ScanIndexForward=False,
    )
    return [u for u in items if not str(u.get("user_id", "")).startswith("EMAIL#")]


# ---------------------------------------------------------------------------
# Public Routes: Landing, Auth, Health
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/health")
def health():
    status_report: Dict[str, Any] = {
        "status": "ok",
        "storage_mode": "local" if is_local_storage_mode() else "aws",
        "aws_region": AWS_REGION,
        "dynamodb_tables": {},
        "sns_configured": bool(SNS_TOPIC_ARN),
    }
    http_code = 200
    try:
        ddb_client = get_dynamodb_resource().meta.client
        for tbl_name in [
            USERS_TABLE_NAME,
            MEASUREMENTS_TABLE_NAME,
            ORDERS_TABLE_NAME,
            FEEDBACK_TABLE_NAME,
        ]:
            try:
                desc = ddb_client.describe_table(TableName=tbl_name)
                status_report["dynamodb_tables"][tbl_name] = desc["Table"]["TableStatus"]
            except (ClientError, BotoCoreError, NoCredentialsError) as exc:
                status_report["dynamodb_tables"][tbl_name] = f"ERROR: {type(exc).__name__}"
                status_report["status"] = "degraded"
                http_code = 503
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        status_report["status"] = "degraded"
        status_report["error"] = type(exc).__name__
        http_code = 503

    if SNS_TOPIC_ARN:
        try:
            get_sns_client().get_topic_attributes(TopicArn=SNS_TOPIC_ARN)
            status_report["sns_status"] = "REACHABLE"
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            status_report["sns_status"] = f"ERROR: {type(exc).__name__}"
            status_report["status"] = "degraded"
            http_code = 503
    else:
        status_report["sns_status"] = "NOT_CONFIGURED"

    return jsonify(status_report), http_code


@app.route("/register", methods=["GET", "POST"])
def register():
    if session.get("user_id"):
        return redirect(dashboard_url_for_role(session.get("role")))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        role = request.form.get("role", "customer").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        specialty = request.form.get("specialty", "").strip()
        exp_raw = request.form.get("experience_years", "0").strip() or "0"

        if len(full_name) < 2 or len(full_name) > 80:
            flash("Full name must be between 2 and 80 characters.", "danger")
            return render_template("register.html")
        if not EMAIL_REGEX.match(email):
            flash("Please provide a valid email address.", "danger")
            return render_template("register.html")
        if len(phone) < 7 or len(phone) > 20:
            flash("Please enter a valid contact phone number (7-20 characters).", "danger")
            return render_template("register.html")
        if role not in ("customer", "tailor"):
            flash("Invalid role selected. Public registration supports Customer or Tailor.", "danger")
            return render_template("register.html")
        if len(password) < 8:
            flash("Password must be at least 8 characters long.", "danger")
            return render_template("register.html")
        if password != confirm_password:
            flash("Password and confirmation do not match.", "danger")
            return render_template("register.html")

        experience_years = 0
        if role == "tailor":
            if not specialty:
                flash("Tailor applicants must enter their tailoring specialty.", "danger")
                return render_template("register.html")
            try:
                experience_years = int(exp_raw)
                if experience_years < 0 or experience_years > 70:
                    raise ValueError()
            except ValueError:
                flash("Experience years must be a whole number between 0 and 70.", "danger")
                return render_template("register.html")

        approval_status = "Approved"

        try:
            create_user_transactionally(
                full_name=full_name,
                email=email,
                phone=phone,
                password=password,
                role=role,
                approval_status=approval_status,
                specialty=specialty if role == "tailor" else "",
                experience_years=experience_years,
            )
            logger.info("Registered new user role=%s approval_status=%s", role, approval_status)
            if role == "tailor":
                flash(
                    "Tailor registration successful! Your account is active and you can now log in.",
                    "success",
                )
            else:
                flash("Registration successful! You can now log in.", "success")
            return redirect(url_for("login"))
        except ClientError as exc:
            if _is_duplicate_email_tx_error(exc):
                flash("An account with this email address already exists.", "danger")
            else:
                code = exc.response.get("Error", {}).get("Code", "")
                reasons = [r.get("Code") for r in exc.response.get("CancellationReasons", [])]
                logger.error("DynamoDB error during register: %s reasons=%s", code, reasons)
                flash(format_aws_error(exc), "danger")
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during register: %s", type(exc).__name__)
            flash(format_aws_error(exc), "danger")

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if session.get("user_id"):
        return redirect(dashboard_url_for_role(session.get("role")))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html")

        try:
            user = find_user_by_email(email)
            if not user or not check_password_hash(user.get("password_hash", ""), password):
                logger.warning("Failed login attempt for email_hash=%s", hash(email))
                flash("Invalid email or password.", "danger")
                return render_template("login.html")

            if user.get("approval_status") == "Rejected":
                flash(
                    "Your tailor application was marked Rejected. Contact the administrator for details.",
                    "danger",
                )
                return render_template("login.html")

            csrf_token = secrets.token_urlsafe(32)
            session.clear()
            session.permanent = True
            session["_csrf_token"] = csrf_token
            session["user_id"] = user["user_id"]
            session["full_name"] = user["full_name"]
            session["email"] = user["email"]
            session["role"] = user["role"]
            session["approval_status"] = user.get("approval_status", "Approved")

            logger.info("User logged in user_id=%s role=%s", user["user_id"], user["role"])
            flash(f"Welcome back, {user['full_name']}!", "success")
            return redirect(dashboard_url_for_role(user["role"]))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during login: %s", type(exc).__name__)
            flash(format_aws_error(exc), "danger")

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
@login_required
def logout():
    user_id = session.get("user_id")
    session.clear()
    logger.info("User logged out user_id=%s", user_id)
    flash("You have been logged out securely.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Customer Routes: Dashboard, Bookings, Measurements, Feedback
# ---------------------------------------------------------------------------
@app.route("/customer/dashboard")
@role_required("customer")
def customer_dashboard():
    tables = get_tables()
    user_id = session["user_id"]
    orders: List[Dict[str, Any]] = []
    measurements: List[Dict[str, Any]] = []
    approved_tailors: List[Dict[str, Any]] = []

    try:
        orders = paginated_query(
            tables["orders"],
            IndexName="GSI_CustomerOrders",
            KeyConditionExpression=Key("customer_id").eq(user_id),
            ScanIndexForward=False,
        )
        measurements = paginated_query(
            tables["measurements"],
            KeyConditionExpression=Key("customer_id").eq(user_id),
        )
        all_tailors = list_users_by_role("tailor")
        approved_tailors = [t for t in all_tailors if t.get("approval_status") == "Approved"]
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed loading customer dashboard: %s", type(exc).__name__)
        flash(format_aws_error(exc), "danger")

    today_str = date.today().isoformat()
    return render_template(
        "customer_dashboard.html",
        orders=orders,
        measurements=measurements,
        approved_tailors=approved_tailors,
        today_str=today_str,
    )


@app.route("/customer/orders/create", methods=["POST"])
@role_required("customer")
def create_order():
    tables = get_tables()
    user_id = session["user_id"]
    customer_name = session.get("full_name", "Customer")

    service_type = request.form.get("service_type", "").strip()
    garment_type = request.form.get("garment_type", "").strip()
    measurement_id = request.form.get("measurement_id", "").strip()
    preferred_tailor_id = request.form.get("tailor_id", "").strip()
    appointment_date_str = request.form.get("appointment_date", "").strip()
    appointment_slot = request.form.get("appointment_slot", "").strip()
    pickup_date_str = request.form.get("pickup_date", "").strip()
    delivery_date_str = request.form.get("delivery_date", "").strip()
    delivery_address = request.form.get("delivery_address", "").strip()
    preferences = request.form.get("preferences", "").strip()

    if service_type not in SERVICE_TYPES:
        flash("Please select a valid tailoring service type.", "danger")
        return redirect(url_for("customer_dashboard"))
    if len(garment_type) < 2 or len(garment_type) > 80:
        flash("Garment type must be between 2 and 80 characters.", "danger")
        return redirect(url_for("customer_dashboard"))
    if appointment_slot not in TIME_SLOTS:
        flash("Please choose a valid appointment time slot.", "danger")
        return redirect(url_for("customer_dashboard"))
    if len(delivery_address) < 5 or len(delivery_address) > 250:
        flash("Please enter a valid pickup/delivery address (5-250 characters).", "danger")
        return redirect(url_for("customer_dashboard"))

    try:
        appt_date = parse_iso_date(appointment_date_str, "Appointment Date")
        pickup_date = parse_iso_date(pickup_date_str, "Pickup Date")
        delivery_date = parse_iso_date(delivery_date_str, "Delivery Date")
    except ValueError as err:
        flash(str(err), "danger")
        return redirect(url_for("customer_dashboard"))

    if appt_date < date.today():
        flash("Appointment date cannot be in the past.", "danger")
        return redirect(url_for("customer_dashboard"))
    if pickup_date < appt_date:
        flash("Pickup date must be on or after the appointment date.", "danger")
        return redirect(url_for("customer_dashboard"))
    if delivery_date < pickup_date:
        flash("Delivery date must be on or after the pickup date.", "danger")
        return redirect(url_for("customer_dashboard"))

    try:
        # Verify measurement profile ownership if provided
        if measurement_id:
            msr_resp = tables["measurements"].get_item(
                Key={"customer_id": user_id, "measurement_id": measurement_id}
            )
            if not msr_resp.get("Item"):
                flash("Selected measurement profile was not found for your account.", "danger")
                return redirect(url_for("customer_dashboard"))
        else:
            measurement_id = "NONE"

        # Prevent customer double-booking on the same date & slot
        existing_customer_orders = paginated_query(
            tables["orders"],
            IndexName="GSI_CustomerOrders",
            KeyConditionExpression=Key("customer_id").eq(user_id),
        )
        for existing in existing_customer_orders:
            if (
                existing.get("status") != "Cancelled"
                and existing.get("appointment_date") == appointment_date_str
                and existing.get("appointment_slot") == appointment_slot
            ):
                flash(
                    f"You already have an active appointment on {appointment_date_str} ({appointment_slot}).",
                    "danger",
                )
                return redirect(url_for("customer_dashboard"))

        assigned_tailor_id = "UNASSIGNED"
        assigned_tailor_name = "Pending Admin Assignment"
        initial_status = "Pending"

        if preferred_tailor_id and preferred_tailor_id != "UNASSIGNED":
            tailor = find_user_by_id(preferred_tailor_id)
            if not tailor or tailor.get("role") != "tailor" or tailor.get("approval_status") != "Approved":
                flash("Selected tailor is not available.", "danger")
                return redirect(url_for("customer_dashboard"))

            # Check tailor slot conflict
            tailor_orders = paginated_query(
                tables["orders"],
                IndexName="GSI_TailorOrders",
                KeyConditionExpression=Key("tailor_id").eq(preferred_tailor_id)
                & Key("appointment_date").eq(appointment_date_str),
            )
            for t_ord in tailor_orders:
                if (
                    t_ord.get("status") != "Cancelled"
                    and t_ord.get("appointment_slot") == appointment_slot
                ):
                    flash(
                        f"Tailor {tailor['full_name']} is already booked for {appointment_date_str} ({appointment_slot}). Choose another slot or leave unassigned.",
                        "danger",
                    )
                    return redirect(url_for("customer_dashboard"))

            assigned_tailor_id = tailor["user_id"]
            assigned_tailor_name = tailor["full_name"]
            initial_status = "Assigned"

        order_id = generate_id("ORD")
        now_iso = utc_now_iso()

        # Publish sanitized confirmation to Amazon SNS (no private address/phone/measurements)
        sns_subject = f"TailorBooking Confirmation: {order_id}"
        sns_message = (
            f"TailorBooking Order Notification\n"
            f"Order ID: {order_id}\n"
            f"Service: {service_type} ({garment_type})\n"
            f"Appointment: {appointment_date_str} at {appointment_slot}\n"
            f"Scheduled Pickup: {pickup_date_str}\n"
            f"Scheduled Delivery: {delivery_date_str}\n"
            f"Current Status: {initial_status}\n"
            f"Assigned Tailor: {assigned_tailor_name}\n"
        )
        sns_ok, sns_msg_id, sns_status_text = publish_sns_notification(sns_subject, sns_message)

        order_item = {
            "order_id": order_id,
            "customer_id": user_id,
            "customer_name": customer_name,
            "tailor_id": assigned_tailor_id,
            "tailor_name": assigned_tailor_name,
            "service_type": service_type,
            "garment_type": garment_type,
            "measurement_id": measurement_id,
            "appointment_date": appointment_date_str,
            "appointment_slot": appointment_slot,
            "pickup_date": pickup_date_str,
            "delivery_date": delivery_date_str,
            "delivery_address": delivery_address,
            "preferences": preferences[:400],
            "status": initial_status,
            "tailor_notes": "",
            "sns_message_id": sns_msg_id or "N/A",
            "sns_status": sns_status_text,
            "version": 1,
            "created_at": now_iso,
            "updated_at": now_iso,
        }

        tables["orders"].put_item(
            Item=order_item,
            ConditionExpression="attribute_not_exists(order_id)",
        )
        logger.info("Created order_id=%s status=%s sns_ok=%s", order_id, initial_status, sns_ok)

        if sns_ok:
            flash(
                f"Booking {order_id} created! Notification published to Amazon SNS (MessageId: {sns_msg_id}). Email delivery requires a confirmed SNS subscription.",
                "success",
            )
        else:
            flash(
                f"Booking {order_id} saved in DynamoDB, but SNS notification was not published ({sns_status_text}).",
                "warning",
            )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed creating order: %s", type(exc).__name__)
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("customer_dashboard"))


@app.route("/customer/orders/<order_id>/cancel", methods=["POST"])
@role_required("customer")
def cancel_order(order_id: str):
    tables = get_tables()
    user_id = session["user_id"]
    try:
        resp = tables["orders"].get_item(Key={"order_id": order_id})
        order = resp.get("Item")
        if not order or order.get("customer_id") != user_id:
            abort(403, description="Order not found or does not belong to your account.")
        if order.get("status") not in ("Pending", "Assigned"):
            flash("Only Pending or Assigned orders can be cancelled by customers.", "warning")
            return redirect(url_for("customer_dashboard"))

        expected_version = int(order.get("version", 1))
        tables["orders"].update_item(
            Key={"order_id": order_id},
            UpdateExpression="SET #s = :cancelled, updated_at = :now, version = :next_v",
            ConditionExpression="attribute_exists(order_id) AND customer_id = :cid AND version = :exp_v",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":cancelled": "Cancelled",
                ":now": utc_now_iso(),
                ":next_v": expected_version + 1,
                ":cid": user_id,
                ":exp_v": expected_version,
            },
        )
        flash(f"Order {order_id} has been cancelled.", "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("customer_dashboard"))


@app.route("/customer/measurements", methods=["GET", "POST"])
@role_required("customer")
def customer_measurements():
    tables = get_tables()
    user_id = session["user_id"]

    if request.method == "POST":
        action = request.form.get("action", "create").strip()
        if action == "delete":
            measurement_id = request.form.get("measurement_id", "").strip()
            try:
                tables["measurements"].delete_item(
                    Key={"customer_id": user_id, "measurement_id": measurement_id},
                    ConditionExpression="attribute_exists(measurement_id)",
                )
                flash(f"Measurement profile {measurement_id} deleted.", "info")
            except (ClientError, BotoCoreError, NoCredentialsError) as exc:
                flash(format_aws_error(exc), "danger")
            return redirect(url_for("customer_measurements"))

        profile_name = request.form.get("profile_name", "").strip()
        unit = request.form.get("unit", "in").strip().lower()
        notes = request.form.get("notes", "").strip()
        measurement_id = request.form.get("measurement_id", "").strip()

        if len(profile_name) < 2 or len(profile_name) > 60:
            flash("Profile name must be between 2 and 60 characters.", "danger")
            return redirect(url_for("customer_measurements"))
        if unit not in ("in", "cm"):
            flash("Measurement unit must be inches (in) or centimeters (cm).", "danger")
            return redirect(url_for("customer_measurements"))

        try:
            chest = parse_positive_decimal(request.form.get("chest", ""), "Chest")
            waist = parse_positive_decimal(request.form.get("waist", ""), "Waist")
            hips = parse_positive_decimal(request.form.get("hips", ""), "Hips")
            shoulder = parse_positive_decimal(request.form.get("shoulder", ""), "Shoulder")
            sleeve_length = parse_positive_decimal(request.form.get("sleeve_length", ""), "Sleeve Length")
            inseam = parse_positive_decimal(request.form.get("inseam", ""), "Inseam")
            neck = parse_positive_decimal(request.form.get("neck", ""), "Neck")
        except ValueError as err:
            flash(str(err), "danger")
            return redirect(url_for("customer_measurements"))

        now_iso = utc_now_iso()
        try:
            if action == "update" and measurement_id:
                tables["measurements"].update_item(
                    Key={"customer_id": user_id, "measurement_id": measurement_id},
                    UpdateExpression=(
                        "SET profile_name=:pn, #u=:u, chest=:c, waist=:w, hips=:h, "
                        "shoulder=:sh, sleeve_length=:sl, inseam=:ins, neck=:n, notes=:nt, updated_at=:now"
                    ),
                    ConditionExpression="attribute_exists(measurement_id)",
                    ExpressionAttributeNames={"#u": "unit"},
                    ExpressionAttributeValues={
                        ":pn": profile_name,
                        ":u": unit,
                        ":c": chest,
                        ":w": waist,
                        ":h": hips,
                        ":sh": shoulder,
                        ":sl": sleeve_length,
                        ":ins": inseam,
                        ":n": neck,
                        ":nt": notes[:300],
                        ":now": now_iso,
                    },
                )
                flash(f"Measurement profile '{profile_name}' updated.", "success")
            else:
                new_id = generate_id("MSR")
                tables["measurements"].put_item(
                    Item={
                        "customer_id": user_id,
                        "measurement_id": new_id,
                        "profile_name": profile_name,
                        "unit": unit,
                        "chest": chest,
                        "waist": waist,
                        "hips": hips,
                        "shoulder": shoulder,
                        "sleeve_length": sleeve_length,
                        "inseam": inseam,
                        "neck": neck,
                        "notes": notes[:300],
                        "created_at": now_iso,
                        "updated_at": now_iso,
                    },
                    ConditionExpression="attribute_not_exists(measurement_id)",
                )
                flash(f"Measurement profile '{profile_name}' saved ({new_id}).", "success")
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(format_aws_error(exc), "danger")

        return redirect(url_for("customer_measurements"))

    profiles: List[Dict[str, Any]] = []
    try:
        profiles = paginated_query(
            tables["measurements"],
            KeyConditionExpression=Key("customer_id").eq(user_id),
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template("measurements.html", profiles=profiles)


@app.route("/customer/feedback", methods=["GET", "POST"])
@role_required("customer")
def customer_feedback():
    tables = get_tables()
    user_id = session["user_id"]

    if request.method == "POST":
        order_id = request.form.get("order_id", "").strip()
        entry_type = request.form.get("entry_type", "Feedback").strip()
        subject = request.form.get("subject", "").strip()
        message = request.form.get("message", "").strip()
        rating_raw = request.form.get("rating", "5").strip()

        if entry_type not in ("Feedback", "Escalation"):
            flash("Invalid entry type.", "danger")
            return redirect(url_for("customer_feedback"))
        if len(subject) < 3 or len(subject) > 100:
            flash("Subject must be between 3 and 100 characters.", "danger")
            return redirect(url_for("customer_feedback"))
        if len(message) < 5 or len(message) > 600:
            flash("Message must be between 5 and 600 characters.", "danger")
            return redirect(url_for("customer_feedback"))

        try:
            rating = int(rating_raw)
            if rating < 1 or rating > 5:
                raise ValueError()
        except ValueError:
            flash("Rating must be between 1 and 5.", "danger")
            return redirect(url_for("customer_feedback"))

        try:
            ord_resp = tables["orders"].get_item(Key={"order_id": order_id})
            order = ord_resp.get("Item")
            if not order or order.get("customer_id") != user_id:
                flash("Selected order was not found on your account.", "danger")
                return redirect(url_for("customer_feedback"))

            feedback_id = generate_id("FDB")
            now_iso = utc_now_iso()
            tables["feedback"].put_item(
                Item={
                    "feedback_id": feedback_id,
                    "order_id": order_id,
                    "customer_id": user_id,
                    "customer_name": session.get("full_name", "Customer"),
                    "entry_type": entry_type,
                    "rating": rating,
                    "subject": subject,
                    "message": message,
                    "escalation_status": "Open" if entry_type == "Escalation" else "N/A",
                    "admin_response": "",
                    "resolved_by": "",
                    "created_at": now_iso,
                    "updated_at": now_iso,
                },
                ConditionExpression="attribute_not_exists(feedback_id)",
            )
            flash(f"{entry_type} submitted successfully ({feedback_id}).", "success")
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(format_aws_error(exc), "danger")
        return redirect(url_for("customer_feedback"))

    orders: List[Dict[str, Any]] = []
    my_entries: List[Dict[str, Any]] = []
    try:
        orders = paginated_query(
            tables["orders"],
            IndexName="GSI_CustomerOrders",
            KeyConditionExpression=Key("customer_id").eq(user_id),
            ScanIndexForward=False,
        )
        all_feedback = paginated_scan(tables["feedback"])
        my_entries = [f for f in all_feedback if f.get("customer_id") == user_id]
        my_entries.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template("feedback.html", orders=orders, entries=my_entries)


# ---------------------------------------------------------------------------
# Tailor Routes: Dashboard & Progress Updates
# ---------------------------------------------------------------------------
@app.route("/tailor/dashboard")
@role_required("tailor")
def tailor_dashboard():
    tables = get_tables()
    user_id = session["user_id"]
    approval_status = "Pending"
    assigned_orders: List[Dict[str, Any]] = []
    linked_measurements: Dict[str, Dict[str, Any]] = {}

    try:
        tailor = find_user_by_id(user_id)
        if tailor:
            approval_status = tailor.get("approval_status", "Pending")
            session["approval_status"] = approval_status

        if approval_status == "Approved":
            assigned_orders = paginated_query(
                tables["orders"],
                IndexName="GSI_TailorOrders",
                KeyConditionExpression=Key("tailor_id").eq(user_id),
            )
            assigned_orders.sort(key=lambda x: x.get("appointment_date", ""))

            # Load ONLY measurement profiles explicitly linked to this tailor's assigned orders
            for order in assigned_orders:
                m_id = order.get("measurement_id", "NONE")
                c_id = order.get("customer_id")
                if m_id and m_id != "NONE" and c_id and order["order_id"] not in linked_measurements:
                    msr_resp = tables["measurements"].get_item(
                        Key={"customer_id": c_id, "measurement_id": m_id}
                    )
                    if msr_resp.get("Item"):
                        linked_measurements[order["order_id"]] = msr_resp["Item"]
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template(
        "tailor_dashboard.html",
        approval_status=approval_status,
        orders=assigned_orders,
        linked_measurements=linked_measurements,
        transitions=TAILOR_TRANSITIONS,
    )


@app.route("/tailor/orders/<order_id>/update", methods=["POST"])
@role_required("tailor")
def tailor_update_order(order_id: str):
    tables = get_tables()
    user_id = session["user_id"]
    new_status = request.form.get("status", "").strip()
    tailor_notes = request.form.get("tailor_notes", "").strip()

    try:
        tailor = find_user_by_id(user_id)
        if not tailor or tailor.get("approval_status") != "Approved":
            abort(403, description="Your tailor account is not approved.")

        ord_resp = tables["orders"].get_item(Key={"order_id": order_id})
        order = ord_resp.get("Item")
        if not order or order.get("tailor_id") != user_id:
            abort(403, description="This order is not assigned to your account.")

        current_status = order.get("status", "")
        allowed_next = TAILOR_TRANSITIONS.get(current_status, [])
        if new_status != current_status and new_status not in allowed_next:
            flash(
                f"Invalid status transition from '{current_status}' to '{new_status}'.",
                "danger",
            )
            return redirect(url_for("tailor_dashboard"))

        expected_version = int(order.get("version", 1))
        tables["orders"].update_item(
            Key={"order_id": order_id},
            UpdateExpression="SET #s = :st, tailor_notes = :tn, updated_at = :now, version = :next_v",
            ConditionExpression="attribute_exists(order_id) AND tailor_id = :tid AND version = :exp_v",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":st": new_status,
                ":tn": tailor_notes[:400],
                ":now": utc_now_iso(),
                ":next_v": expected_version + 1,
                ":tid": user_id,
                ":exp_v": expected_version,
            },
        )

        # Publish SNS notification when garment reaches milestone status
        if new_status in ("Ready for Pickup", "Out for Delivery", "Completed"):
            publish_sns_notification(
                subject=f"TailorBooking Update: {order_id} ({new_status})",
                message=(
                    f"Order ID: {order_id}\n"
                    f"Service: {order.get('service_type')} ({order.get('garment_type')})\n"
                    f"Updated Status: {new_status}\n"
                    f"Scheduled Delivery: {order.get('delivery_date')}\n"
                ),
            )

        flash(f"Order {order_id} updated to '{new_status}'.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("tailor_dashboard"))


# ---------------------------------------------------------------------------
# Admin Routes: Approvals, Order Assignment, Escalations, SNS Test
# ---------------------------------------------------------------------------
@app.route("/admin/dashboard")
@role_required("admin")
def admin_dashboard():
    tables = get_tables()
    status_filter = request.args.get("status", "ALL").strip()

    tailors: List[Dict[str, Any]] = []
    orders: List[Dict[str, Any]] = []
    feedback_entries: List[Dict[str, Any]] = []

    try:
        tailors = list_users_by_role("tailor")
        orders = paginated_scan(tables["orders"])
        orders.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        if status_filter != "ALL":
            orders = [o for o in orders if o.get("status") == status_filter]

        feedback_entries = paginated_scan(tables["feedback"])
        feedback_entries.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    approved_tailors = [t for t in tailors if t.get("approval_status") == "Approved"]
    return render_template(
        "admin_dashboard.html",
        tailors=tailors,
        approved_tailors=approved_tailors,
        orders=orders,
        feedback_entries=feedback_entries,
        status_filter=status_filter,
        aws_region=AWS_REGION,
        sns_configured=bool(SNS_TOPIC_ARN),
    )


@app.route("/admin/tailors/<tailor_id>/decision", methods=["POST"])
@role_required("admin")
def admin_decide_tailor(tailor_id: str):
    tables = get_tables()
    decision = request.form.get("decision", "").strip()
    if decision not in ("Approved", "Rejected"):
        flash("Invalid decision value.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        tables["users"].update_item(
            Key={"user_id": tailor_id},
            UpdateExpression="SET approval_status = :st, updated_at = :now",
            ConditionExpression="attribute_exists(user_id) AND #r = :tailor_role",
            ExpressionAttributeNames={"#r": "role"},
            ExpressionAttributeValues={
                ":st": decision,
                ":now": utc_now_iso(),
                ":tailor_role": "tailor",
            },
        )
        flash(f"Tailor {tailor_id} marked as {decision}.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/orders/<order_id>/manage", methods=["POST"])
@role_required("admin")
def admin_manage_order(order_id: str):
    tables = get_tables()
    tailor_id = request.form.get("tailor_id", "UNASSIGNED").strip()
    new_status = request.form.get("status", "").strip()
    pickup_date_str = request.form.get("pickup_date", "").strip()
    delivery_date_str = request.form.get("delivery_date", "").strip()

    if new_status not in ORDER_STATUSES:
        flash("Invalid order status.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        pickup_dt = parse_iso_date(pickup_date_str, "Pickup Date")
        delivery_dt = parse_iso_date(delivery_date_str, "Delivery Date")
        if delivery_dt < pickup_dt:
            flash("Delivery date must be on or after pickup date.", "danger")
            return redirect(url_for("admin_dashboard"))
    except ValueError as err:
        flash(str(err), "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        ord_resp = tables["orders"].get_item(Key={"order_id": order_id})
        order = ord_resp.get("Item")
        if not order:
            flash(f"Order {order_id} was not found.", "danger")
            return redirect(url_for("admin_dashboard"))

        tailor_name = "Pending Admin Assignment"
        if tailor_id != "UNASSIGNED":
            tailor = find_user_by_id(tailor_id)
            if not tailor or tailor.get("role") != "tailor" or tailor.get("approval_status") != "Approved":
                flash("Selected tailor must be an approved tailor.", "danger")
                return redirect(url_for("admin_dashboard"))
            tailor_name = tailor["full_name"]
            if new_status == "Pending":
                new_status = "Assigned"

        expected_version = int(order.get("version", 1))
        tables["orders"].update_item(
            Key={"order_id": order_id},
            UpdateExpression=(
                "SET tailor_id = :tid, tailor_name = :tn, #s = :st, "
                "pickup_date = :pd, delivery_date = :dd, updated_at = :now, version = :next_v"
            ),
            ConditionExpression="attribute_exists(order_id) AND version = :exp_v",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":tid": tailor_id,
                ":tn": tailor_name,
                ":st": new_status,
                ":pd": pickup_date_str,
                ":dd": delivery_date_str,
                ":now": utc_now_iso(),
                ":next_v": expected_version + 1,
                ":exp_v": expected_version,
            },
        )
        flash(f"Order {order_id} updated (Tailor: {tailor_name}, Status: {new_status}).", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/feedback/<feedback_id>/resolve", methods=["POST"])
@role_required("admin")
def admin_resolve_feedback(feedback_id: str):
    tables = get_tables()
    escalation_status = request.form.get("escalation_status", "").strip()
    admin_response = request.form.get("admin_response", "").strip()

    if escalation_status not in ("N/A", "Open", "In Review", "Resolved"):
        flash("Invalid escalation status.", "danger")
        return redirect(url_for("admin_dashboard"))
    if len(admin_response) < 3 or len(admin_response) > 500:
        flash("Admin response must be between 3 and 500 characters.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        tables["feedback"].update_item(
            Key={"feedback_id": feedback_id},
            UpdateExpression=(
                "SET escalation_status = :es, admin_response = :ar, "
                "resolved_by = :rb, updated_at = :now"
            ),
            ConditionExpression="attribute_exists(feedback_id)",
            ExpressionAttributeValues={
                ":es": escalation_status,
                ":ar": admin_response,
                ":rb": session.get("full_name", "Admin"),
                ":now": utc_now_iso(),
            },
        )
        flash(f"Entry {feedback_id} updated ({escalation_status}).", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/sns-test", methods=["POST"])
@role_required("admin")
def admin_sns_test():
    ok, msg_id, status_msg = publish_sns_notification(
        subject="TailorBooking Admin Verification Test",
        message=(
            "This is a sanitized verification test from the TailorBooking Admin Dashboard.\n"
            f"Timestamp (UTC): {utc_now_iso()}\n"
            "No customer PII is included in SNS topic broadcasts.\n"
        ),
    )
    if ok:
        flash(
            f"Test notification accepted by Amazon SNS (MessageId: {msg_id}). Confirm your email subscription to receive it.",
            "success",
        )
    else:
        flash(f"SNS test failed: {status_msg}", "danger")
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(400)
def bad_request_error(error):
    return render_template("error.html", code=400, title="Bad Request", message=str(error.description)), 400


@app.errorhandler(403)
def forbidden_error(error):
    return render_template("error.html", code=403, title="Access Denied", message=str(error.description)), 403


@app.errorhandler(404)
def not_found_error(_error):
    return (
        render_template(
            "error.html",
            code=404,
            title="Page Not Found",
            message="The requested page does not exist.",
        ),
        404,
    )


@app.errorhandler(500)
def internal_error(error):
    logger.exception("Unhandled server error: %s", error)
    return (
        render_template(
            "error.html",
            code=500,
            title="Server Error",
            message="An internal error occurred. Please check application logs.",
        ),
        500,
    )


# ---------------------------------------------------------------------------
# Secure Flask CLI Commands (Admin Bootstrap & Synthetic Lab Seeding)
# ---------------------------------------------------------------------------
@app.cli.command("init-admin")
@click.option("--email", envvar="ADMIN_EMAIL", prompt="Admin email")
@click.option("--name", envvar="ADMIN_NAME", default="TailorBooking Admin", prompt="Admin full name")
@click.option(
    "--password",
    envvar="ADMIN_PASSWORD",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
)
def init_admin_command(email: str, name: str, password: str) -> None:
    """Create the initial Administrator account securely in DynamoDB."""
    email_clean = email.strip().lower()
    if not EMAIL_REGEX.match(email_clean):
        raise click.ClickException("Invalid email address.")
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters.")

    try:
        user = create_user_transactionally(
            full_name=name,
            email=email_clean,
            phone="000-000-0000",
            password=password,
            role="admin",
            approval_status="Approved",
        )
        click.echo(f"Created Admin user {user['user_id']} for {user['email']}.")
    except ClientError as exc:
        if _is_duplicate_email_tx_error(exc):
            raise click.ClickException("An account with that email already exists.")
        raise click.ClickException(format_aws_error(exc))


@app.cli.command("seed-sample-data")
@click.option(
    "--demo-password",
    envvar="DEMO_USER_PASSWORD",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Password to assign to synthetic lab accounts (Customer, Approved Tailor, Pending Tailor).",
)
def seed_sample_data_command(demo_password: str) -> None:
    """Populate synthetic sample data for student lab verification."""
    if len(demo_password) < 8:
        raise click.ClickException("Demo password must be at least 8 characters.")

    tables = get_tables()
    now_iso = utc_now_iso()

    try:
        customer = create_user_transactionally(
            full_name="Amina Patel (Sample Customer)",
            email="customer.demo@example.com",
            phone="555-0101",
            password=demo_password,
            role="customer",
            approval_status="Approved",
        )
        tailor = create_user_transactionally(
            full_name="Marco Rossi (Sample Tailor)",
            email="tailor.demo@example.com",
            phone="555-0102",
            password=demo_password,
            role="tailor",
            approval_status="Approved",
            specialty="Bespoke Suits & Formal Alterations",
            experience_years=8,
        )
        pending_tailor = create_user_transactionally(
            full_name="Lina Chen (Pending Tailor)",
            email="tailor.pending@example.com",
            phone="555-0103",
            password=demo_password,
            role="tailor",
            approval_status="Pending",
            specialty="Bridal & Evening Wear",
            experience_years=5,
        )
    except ClientError as exc:
        raise click.ClickException(f"Could not seed sample users: {format_aws_error(exc)}")

    msr_id = generate_id("MSR")
    tables["measurements"].put_item(
        Item={
            "customer_id": customer["user_id"],
            "measurement_id": msr_id,
            "profile_name": "Formal Blazer Profile",
            "unit": "in",
            "chest": Decimal("38.50"),
            "waist": Decimal("32.00"),
            "hips": Decimal("39.00"),
            "shoulder": Decimal("17.50"),
            "sleeve_length": Decimal("24.50"),
            "inseam": Decimal("31.00"),
            "neck": Decimal("15.50"),
            "notes": "Prefer slim lapel and breathable lining.",
            "created_at": now_iso,
            "updated_at": now_iso,
        }
    )

    ord_id = generate_id("ORD")
    today = date.today()
    appt_str = today.isoformat()
    pickup_str = today.fromordinal(today.toordinal() + 2).isoformat()
    delivery_str = today.fromordinal(today.toordinal() + 5).isoformat()

    tables["orders"].put_item(
        Item={
            "order_id": ord_id,
            "customer_id": customer["user_id"],
            "customer_name": customer["full_name"],
            "tailor_id": tailor["user_id"],
            "tailor_name": tailor["full_name"],
            "service_type": "Custom Stitching",
            "garment_type": "Two-Piece Linen Suit",
            "measurement_id": msr_id,
            "appointment_date": appt_str,
            "appointment_slot": "10:00-11:00",
            "pickup_date": pickup_str,
            "delivery_date": delivery_str,
            "delivery_address": "100 Sample Studio Lane, Suite 4B",
            "preferences": "Navy linen fabric, two-button jacket.",
            "status": "Assigned",
            "tailor_notes": "Initial fabric cut scheduled.",
            "sns_message_id": "SEEDED-SAMPLE",
            "sns_status": "Sample Seeded Record",
            "version": 1,
            "created_at": now_iso,
            "updated_at": now_iso,
        }
    )

    fdb_id = generate_id("FDB")
    tables["feedback"].put_item(
        Item={
            "feedback_id": fdb_id,
            "order_id": ord_id,
            "customer_id": customer["user_id"],
            "customer_name": customer["full_name"],
            "entry_type": "Escalation",
            "rating": 4,
            "subject": "Sample Delivery Window Request",
            "message": "Could the delivery window be shifted to afternoon on the scheduled date?",
            "escalation_status": "Open",
            "admin_response": "",
            "resolved_by": "",
            "created_at": now_iso,
            "updated_at": now_iso,
        }
    )

    click.echo(
        "Seeded synthetic sample data:\n"
        f"  Customer: customer.demo@example.com ({customer['user_id']})\n"
        f"  Approved Tailor: tailor.demo@example.com ({tailor['user_id']})\n"
        f"  Pending Tailor: tailor.pending@example.com ({pending_tailor['user_id']})\n"
        f"  Measurement: {msr_id} | Order: {ord_id} | Escalation: {fdb_id}"
    )


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
