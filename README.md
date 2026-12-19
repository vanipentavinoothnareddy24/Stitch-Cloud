# Stitch-Cloud (TailorBooking)

**Stitch-Cloud** is a cloud-native tailoring appointment, custom stitching, order tracking, and delivery scheduling web application built with **Python**, **Flask**, **Werkzeug**, **Boto3**, and **Gunicorn**, designed for **Amazon EC2** and backed by **Amazon DynamoDB**, **Amazon SNS**, and **AWS IAM**.

It also includes an automatic **Local Development Mode** (`local_aws_mock.py`) so you can run, test, and explore every feature on `localhost` before provisioning AWS credentials.

---

## Table of Contents

- [Key Features](#key-features)
- [Live Deployment Details](#live-deployment-details)
- [Architecture & Tech Stack](#architecture--tech-stack)
- [Project Structure](#project-structure)
- [Quick Start (Local Development)](#quick-start-local-development)
- [AWS Infrastructure Setup](#aws-infrastructure-setup)
  - [1. Amazon DynamoDB Tables & GSIs](#1-amazon-dynamodb-tables--gsis)
  - [2. Amazon SNS Topic & Email Subscription](#2-amazon-sns-topic--email-subscription)
  - [3. Least-Privilege IAM Policy & EC2 Role](#3-least-privilege-iam-policy--ec2-role)
- [EC2 Production Deployment](#ec2-production-deployment)
- [Environment Variables](#environment-variables)
- [CLI Management Commands](#cli-management-commands)
- [Security & Reliability Highlights](#security--reliability-highlights)
- [Troubleshooting](#troubleshooting)

---

## Key Features

### Customers
- **Account & Profile Management:** Secure registration and login with PBKDF2-SHA256 password hashing and atomic duplicate-email prevention.
- **Measurement Profiles (`in` / `cm`):** Full CRUD for reusable body measurement profiles (chest, waist, hips, shoulder, sleeve length, inseam, neck, and fit notes).
- **Conflict-Checked Appointment Booking:** Schedule Custom Stitching, Alteration, Bridal & Formal, or Express Repair orders with appointment slots, pickup/delivery date validation, and double-booking prevention.
- **Real-Time Tracking & Feedback:** Track order status, cancel eligible orders (`Pending` / `Assigned`), and submit ratings or escalations.

### Tailors
- **Instant Onboarding:** Newly registered tailors are activated directly and immediately available in the booking workflow.
- **Tailor Workbench:** View assigned orders alongside linked customer measurement profiles and preferences.
- **Controlled Progress Transitions:** Advance orders through `Assigned` → `In Progress` → `Ready for Pickup` → `Out for Delivery` → `Completed` with optimistic locking (`version`).

### Administrators
- **Operations Dashboard:** Monitor registered tailors, filter orders by status, assign or reassign tailors, and adjust pickup/delivery dates.
- **Escalation Resolution:** Review customer feedback and resolve open escalations with response notes.
- **SNS Verification:** Trigger live Amazon SNS test notifications directly from the Admin Dashboard.

---

## Live Deployment Details

**Stitch-Cloud** is deployed and running live on AWS (`ap-southeast-2`):

| Component | Deployment Configuration |
|---|---|
| **Live Application URL** | `http://3.26.60.8:5000` |
| **Health Check Endpoint** | `http://3.26.60.8:5000/health` |
| **AWS Region** | `ap-southeast-2` (Asia Pacific — Sydney) |
| **Compute & Server** | Amazon EC2 (`TailorBooking-Server`, Amazon Linux 2023) |
| **WSGI & Process Manager** | Gunicorn (`--workers 2 --worker-class gthread --threads 8 --timeout 60`) managed by `systemd` (`tailorbooking.service`) |
| **Database** | Amazon DynamoDB (`PAY_PER_REQUEST`): `TailorBooking_Users`, `TailorBooking_Measurements`, `TailorBooking_Orders`, `TailorBooking_Feedback` |
| **Notifications** | Amazon SNS Standard Topic (`TailorBooking-Notifications`) with confirmed email subscription |
| **Access Control** | AWS IAM Role (`TailorBooking-EC2-Role`) via IMDSv2 + least-privilege `TailorBooking-AppPolicy` (no hardcoded credentials) |
| **Security Group** | `TailorBooking-SG` (Inbound TCP `22` & `5000`) |

---

## Architecture & Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Web Framework** | Python 3.9+, Flask 3, Jinja2 | Routing, RBAC, CSRF protection, server-rendered templates |
| **Security & WSGI** | Werkzeug, Gunicorn | `pbkdf2:sha256` password hashing, production multi-worker WSGI server |
| **Database** | Amazon DynamoDB (`PAY_PER_REQUEST`) | 4 On-Demand NoSQL tables with GSIs, conditional writes, and transactions |
| **Notifications** | Amazon SNS (Standard Topic) | Sanitized booking confirmations and milestone status email alerts |
| **Compute & Auth** | Amazon EC2 (AL2023) + AWS IAM | `systemd`-managed service authenticating via EC2 IAM Instance Profile (IMDSv2) |
| **Local Fallback** | `local_aws_mock.py` | JSON-backed local DynamoDB & SNS emulator when AWS credentials are unset |

```text
Browser (HTTP :5000)
   │
   ▼
Amazon EC2 (Gunicorn + systemd) ──[IAM Role via IMDSv2]──▶ Amazon DynamoDB (4 Tables + GSIs)
   │
   └──[Sanitized Payloads, No PII]──▶ Amazon SNS Topic ──▶ Confirmed Email Subscribers
```

---

## Project Structure

```text
Stitch-Cloud/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── customer_dashboard.html
│   ├── measurements.html
│   ├── feedback.html
│   ├── tailor_dashboard.html
│   ├── admin_dashboard.html
│   └── error.html
├── app.py                 # Main Flask application, routes, RBAC, DynamoDB/SNS integration, CLI
├── local_aws_mock.py      # Local JSON-persisted DynamoDB & SNS mock for offline development
├── requirements.txt       # Python dependencies
├── .env.example           # Environment variable template
├── .gitignore             # Excludes .env, virtualenvs, caches, and local_db.json
└── README.md
```

---

## Quick Start (Local Development)

When `STORAGE_BACKEND=auto` (default) and no AWS credentials are configured, the app automatically stores data in `local_db.json` and logs SNS notifications locally.

### Windows (PowerShell)

```powershell
git clone https://github.com/vanipentavinoothnareddy24/Stitch-Cloud.git
cd Stitch-Cloud

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt

copy .env.example .env
# Generate a secret key and set FLASK_SECRET_KEY in .env:
python -c "import secrets; print(secrets.token_hex(32))"

# Optional: create an Admin user and sample data
flask --app app.py init-admin
flask --app app.py seed-sample-data

python app.py
```

### Linux / macOS

```bash
git clone https://github.com/vanipentavinoothnareddy24/Stitch-Cloud.git
cd Stitch-Cloud

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

cp .env.example .env
python3 -c "import secrets; print(secrets.token_hex(32))"  # Paste into .env as FLASK_SECRET_KEY

flask --app app.py init-admin
python3 app.py
```

Open **`http://127.0.0.1:5000`** in your browser and check **`http://127.0.0.1:5000/health`** (`"status": "ok"`).

---

## AWS Infrastructure Setup

Use **`us-east-1` (US East — N. Virginia)** or your chosen Region (this deployment uses **`ap-southeast-2`**) consistently across `AWS_REGION`, DynamoDB, SNS, EC2, and IAM policies.

### 1. Amazon DynamoDB Tables & GSIs

Open **AWS Console → DynamoDB → Tables → Create table**, choose **Customize settings → Capacity mode: On-demand (`PAY_PER_REQUEST`)**, and create all Global Secondary Indexes with **Attribute projections: All**:

| # | Table Name | Partition Key (PK) | Sort Key (SK) | Global Secondary Indexes (GSIs) |
|---|---|---|---|---|
| 1 | `TailorBooking_Users` | `user_id` (`String`) | *(none)* | `GSI_Email` (PK: `email` `String`)<br>`GSI_Role` (PK: `role` `String`, SK: `created_at` `String`) |
| 2 | `TailorBooking_Measurements` | `customer_id` (`String`) | `measurement_id` (`String`) | *(none)* |
| 3 | `TailorBooking_Orders` | `order_id` (`String`) | *(none)* | `GSI_CustomerOrders` (PK: `customer_id` `String`, SK: `created_at` `String`)<br>`GSI_TailorOrders` (PK: `tailor_id` `String`, SK: `appointment_date` `String`) |
| 4 | `TailorBooking_Feedback` | `feedback_id` (`String`) | *(none)* | `GSI_OrderFeedback` (PK: `order_id` `String`, SK: `created_at` `String`)<br>`GSI_EscalationStatus` (PK: `entry_type` `String`, SK: `created_at` `String`) |

Wait until all four tables show **Active**.

### 2. Amazon SNS Topic & Email Subscription

1. Open **Amazon SNS → Topics → Create topic** → select **Standard**, name it **`TailorBooking-Notifications`**, and create it.
2. Copy the **Topic ARN**: `arn:aws:sns:us-east-1:<YOUR_ACCOUNT_ID>:TailorBooking-Notifications`.
3. Click **Create subscription** → **Protocol:** `Email` → **Endpoint:** your email address.
4. Open the confirmation email from *AWS Notifications* and click **Confirm subscription** within 48 hours so the status becomes **`Confirmed`**.

### 3. Least-Privilege IAM Policy & EC2 Role

1. Open **IAM → Policies → Create policy → JSON**, paste the policy below (replace `<YOUR_ACCOUNT_ID>`), and save as **`TailorBooking-AppPolicy`**:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TailorBookingDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:Scan",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Users",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Users/index/*",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Measurements",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Orders",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Orders/index/*",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Feedback",
        "arn:aws:dynamodb:us-east-1:<YOUR_ACCOUNT_ID>:table/TailorBooking_Feedback/index/*"
      ]
    },
    {
      "Sid": "TailorBookingSNSPublish",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:GetTopicAttributes"
      ],
      "Resource": "arn:aws:sns:us-east-1:<YOUR_ACCOUNT_ID>:TailorBooking-Notifications"
    }
  ]
}
```

2. Open **IAM → Roles → Create role** → **Trusted entity:** `AWS service` → **Use case:** `EC2` → attach **`TailorBooking-AppPolicy`** → name it **`TailorBooking-EC2-Role`**.

---

## EC2 Production Deployment

1. **Launch an EC2 instance (`TailorBooking-Server`):**
   - **AMI:** Amazon Linux 2023 (64-bit x86), **Instance type:** `t2.micro` or `t3.micro`
   - **Security Group (`TailorBooking-SG`):** Inbound TCP `22` (My IP) and TCP `5000` (My IP)
   - **IAM Instance Profile:** `TailorBooking-EC2-Role`

2. **Install dependencies and clone the repository over SSH:**
   ```bash
   sudo dnf update -y
   sudo dnf install -y python3 python3-pip git
   git clone https://github.com/vanipentavinoothnareddy24/Stitch-Cloud.git /home/ec2-user/Stitch-Cloud
   cd /home/ec2-user/Stitch-Cloud
   python3 -m venv venv
   source venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

3. **Verify the IAM Instance Profile:**
   ```bash
   python3 -c "import boto3; print(boto3.client('sts').get_caller_identity()['Arn'])"
   ```

4. **Create `/etc/tailorbooking.env`:**
   ```bash
   python3 -c "import secrets; print(secrets.token_hex(32))"
   sudo cp .env.example /etc/tailorbooking.env
   sudo chown root:ec2-user /etc/tailorbooking.env
   sudo chmod 640 /etc/tailorbooking.env
   sudo nano /etc/tailorbooking.env
   ```
   Set `FLASK_SECRET_KEY`, `SNS_TOPIC_ARN`, and `STORAGE_BACKEND=aws`.

5. **Bootstrap the Admin account:**
   ```bash
   set -a && source /etc/tailorbooking.env && set +a
   flask --app app.py init-admin
   ```

6. **Create `/etc/systemd/system/tailorbooking.service`:**
   ```ini
   [Unit]
   Description=Gunicorn service for Stitch-Cloud TailorBooking Flask App
   After=network.target

   [Service]
   User=ec2-user
   Group=ec2-user
   WorkingDirectory=/home/ec2-user/Stitch-Cloud
   EnvironmentFile=/etc/tailorbooking.env
   ExecStart=/home/ec2-user/Stitch-Cloud/venv/bin/gunicorn --workers 2 --worker-class gthread --threads 8 --timeout 60 --bind 0.0.0.0:5000 app:app
   Restart=always
   RestartSec=5

   [Install]
   WantedBy=multi-user.target
   ```

7. **Start and verify the service:**
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now tailorbooking
   sudo systemctl status tailorbooking
   curl -i http://127.0.0.1:5000/health
   ```

8. **Deploying updates later:**
   ```bash
   cd /home/ec2-user/Stitch-Cloud
   git pull origin main
   source venv/bin/activate
   pip install -r requirements.txt
   sudo systemctl restart tailorbooking
   ```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `FLASK_SECRET_KEY` | *(ephemeral if unset)* | 64-char hex secret used to sign Flask session cookies |
| `STORAGE_BACKEND` | `auto` | `auto` (uses AWS if credentials exist, else local JSON), `aws`, or `local` |
| `AWS_REGION` | `us-east-1` | AWS Region for DynamoDB and SNS |
| `DYNAMODB_USERS_TABLE` | `TailorBooking_Users` | DynamoDB Users table name |
| `DYNAMODB_MEASUREMENTS_TABLE` | `TailorBooking_Measurements` | DynamoDB Measurements table name |
| `DYNAMODB_ORDERS_TABLE` | `TailorBooking_Orders` | DynamoDB Orders table name |
| `DYNAMODB_FEEDBACK_TABLE` | `TailorBooking_Feedback` | DynamoDB Feedback table name |
| `SNS_TOPIC_ARN` | `""` | Target Amazon SNS Topic ARN |
| `SESSION_COOKIE_SECURE` | `false` | Set `true` when serving behind HTTPS / TLS |
| `PORT` | `5000` | HTTP server port |
| `LOG_LEVEL` | `INFO` | Python logging level |
| `FLASK_DEBUG` | `false` | Flask debug mode (`false` in production) |

---

## CLI Management Commands

| Command | Description |
|---|---|
| `flask --app app.py init-admin` | Creates an Administrator account securely (`ADMIN_EMAIL`, `ADMIN_NAME`, `ADMIN_PASSWORD`) |
| `flask --app app.py seed-sample-data` | Populates sample customer, tailor, measurement, order, and escalation records (`DEMO_USER_PASSWORD`) |

---

## Security & Reliability Highlights

- **Zero Hardcoded AWS Keys:** Uses EC2 IAM Instance Profile (`IMDSv2`) via `boto3` on AWS.
- **CSRF Protection & Secure Cookies:** All `POST` forms validate per-session CSRF tokens using constant-time `hmac.compare_digest`; session cookies are `HttpOnly` and `SameSite=Lax`.
- **Atomic Registration:** Uses DynamoDB `TransactWriteItems` with an `EMAIL#<email>` lock item to prevent duplicate registrations under concurrency.
- **Optimistic Locking:** Order updates enforce `version` condition checks to prevent silent concurrent overwrites.
- **Privacy-Safe SNS Payloads:** Only order ID, service type, dates, and status are published to SNS—never phone numbers, home addresses, or body measurements.

---

## Troubleshooting

- **`NoCredentialsError` on EC2:** Attach `TailorBooking-EC2-Role` to the EC2 instance (**Actions → Security → Modify IAM role**).
- **`AccessDeniedException`:** Verify the AWS Account ID, `us-east-1` Region, table names, and `/index/*` ARNs in `TailorBooking-AppPolicy`.
- **`ValidationException` on query:** Ensure `GSI_Email`, `GSI_Role`, `GSI_CustomerOrders`, and `GSI_TailorOrders` exist and are **Active**.
- **SNS emails not arriving:** Confirm the subscription link in your inbox (including Spam/Junk) within 48 hours.
- **Port `5000` unreachable:** Verify `TailorBooking-SG` allows inbound TCP `5000` from your current IP and check `sudo journalctl -u tailorbooking -n 50`.
