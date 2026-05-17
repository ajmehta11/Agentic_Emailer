"""
Job Application Outreach Agent — Gmail Watch Edition
======================================================
Runs once, listens forever. Triggers the full pipeline the moment
a new application confirmation email lands in your inbox.

Setup:
  pip install google-auth google-auth-oauthlib google-api-python-client
              openai requests python-dotenv google-cloud-pubsub

.env file (same directory):
  OPENAI_API_KEY=your_key
  APOLLO_API_KEY=your_key
  GOOGLE_CLOUD_PROJECT=your_gcp_project_id   # e.g. my-project-123456
  PUBSUB_TOPIC=gmail-watch                   # topic name you create
  PUBSUB_SUBSCRIPTION=gmail-watch-sub        # subscription name you create

credentials.json must be in the same directory (from Google Cloud Console).
"""

import os
import json
import base64
import pickle
import time
import requests
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email import encoders
from dotenv import load_dotenv
from openai import OpenAI
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
from google.cloud import pubsub_v1

os.environ["GOOGLE_CLOUD_PROJECT"] = "applybot-496501"

load_dotenv()

OPENAI_API_KEY    = os.getenv("OPENAI_API_KEY")
APOLLO_API_KEY    = os.getenv("APOLLO_API_KEY")
GCP_PROJECT       = os.getenv("GOOGLE_CLOUD_PROJECT")
PUBSUB_TOPIC      = os.getenv("PUBSUB_TOPIC", "gmail-watch")
PUBSUB_SUB        = os.getenv("PUBSUB_SUBSCRIPTION", "gmail-watch-sub")
RESUME_PATH       = "/Users/aryanmehta/Desktop/Agentic_Emailer/Aryan_Mehta_Resume.pdf"

SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/gmail.send",
    "https://www.googleapis.com/auth/gmail.modify",
]

WATCH_RENEWAL_SECONDS = 6 * 24 * 60 * 60  # renew every 6 days (watch expires at 7)

# ── Templates ────────────────────────────────────────────────────────────────

TEMPLATE_EMPLOYEE = """Hi {name},

Hope you're doing well. I came across the {role} role at {company}, and it looks like a strong fit for my background.

Quick TLDR about me:
• Currently working as an AI Engineer at Age Brilliantly, where I built agentic AI workflows for automated lead generation, structured data extraction from web/news sources, CRM enrichment using Apollo APIs, and personalized outreach automation.
• Built and deployed production ML and LLM systems at Seagate, working end to end from problem definition to deployment and impact.
• Strong foundation in machine learning, statistics, and applied modeling, with hands-on experience across NLP, LLMs, data pipelines, and cloud deployment.
• Recently graduated with a Masters degree in Computational Data Science from CMU.

If you're open to a conversation, I'd love to connect. Even 15 minutes would mean a lot.

Regards,
Aryan"""

TEMPLATE_RECRUITER = """Hi {name},

Hope you're doing well. I recently came across opportunities at {company} and wanted to reach out as they seemed very aligned with my background and interests.

Quick TLDR about me:
• I've built and deployed production ML and LLM systems at Seagate, working end to end from problem definition to deployment and impact.
• Currently working as an AI Engineer at Age Brilliantly, where I built agentic AI workflows for automated lead generation, structured data extraction from web/news sources, CRM enrichment using Apollo APIs, and personalized outreach automation.
• Strong foundation in machine learning, statistics, and applied modeling, with hands-on experience across NLP, LLMs, data pipelines, and cloud deployment.
• I recently graduated with a Masters degree in Computational Data Science from CMU.

I have attached my resume, and have also applied to the job post on your website. Please let me know if there's anything I can do to expedite a conversation with yourself, or another member on your team. I can be reached at 4123203464 or ajmehta@alumni.cmu.edu.

Regards,
Aryan"""

# ── Gmail auth ────────────────────────────────────────────────────────────────

def get_gmail_service():
    creds = None
    if os.path.exists("token.pickle"):
        with open("token.pickle", "rb") as f:
            creds = pickle.load(f)
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file("credentials.json", SCOPES)
            creds = flow.run_local_server(port=0)
        with open("token.pickle", "wb") as f:
            pickle.dump(creds, f)
    return build("gmail", "v1", credentials=creds)


# ── Gmail Watch ───────────────────────────────────────────────────────────────

def start_watch(service):
    topic_name = "projects/applybot-496501/topics/gmail-watch"
    response = service.users().watch(
        userId="me",
        body={
            "topicName": topic_name,
            "labelIds": ["INBOX"],          # only watch inbox
        }
    ).execute()
    history_id = response.get("historyId")
    print(f"✅ Gmail watch started. historyId: {history_id}")
    return history_id


def save_history_id(history_id):
    with open("last_history_id.txt", "w") as f:
        f.write(str(history_id))


def load_history_id():
    if os.path.exists("last_history_id.txt"):
        with open("last_history_id.txt") as f:
            return f.read().strip()
    return None


# ── Fetch new emails since last historyId ─────────────────────────────────────

def fetch_new_emails(service, start_history_id):
    """Returns list of new message dicts since start_history_id."""
    try:
        history = service.users().history().list(
            userId="me",
            startHistoryId=start_history_id,
            historyTypes=["messageAdded"],
            labelId="INBOX",
        ).execute()
    except Exception as e:
        print(f"⚠️  History fetch error: {e}")
        return []

    messages = []
    for record in history.get("history", []):
        for added in record.get("messagesAdded", []):
            msg_id = added["message"]["id"]
            try:
                full = service.users().messages().get(
                    userId="me", id=msg_id, format="full"
                ).execute()
                headers = {h["name"]: h["value"] for h in full["payload"]["headers"]}
                subject = headers.get("Subject", "")
                sender  = headers.get("From", "")

                body = ""
                parts = full.get("payload", {}).get("parts", [full.get("payload", {})])
                for part in parts:
                    if part.get("mimeType") == "text/plain":
                        data = part.get("body", {}).get("data", "")
                        if data:
                            body = base64.urlsafe_b64decode(data).decode("utf-8", errors="ignore")
                            break

                messages.append({"subject": subject, "from": sender, "body": body[:2000]})
            except Exception as e:
                print(f"  ⚠️  Could not fetch message {msg_id}: {e}")

    return messages


# ── Single LLM call: filter + extract ────────────────────────────────────────

def extract_applications(emails):
    if not emails:
        return []

    client = OpenAI(api_key=OPENAI_API_KEY)
    emails_text = "\n\n---\n\n".join(
        f"EMAIL {i+1}\nFrom: {e['from']}\nSubject: {e['subject']}\nBody: {e['body']}"
        for i, e in enumerate(emails)
    )

    prompt = f"""You are an assistant helping a job seeker.

Below are {len(emails)} emails. Identify ONLY those that are job application confirmation emails
(e.g. "Thank you for applying", "We received your application", "Your application has been submitted").

For each match return a JSON array. Each object must have:
- company_name (string)
- job_role (string)
- domain (string): company domain e.g. "google.com" (infer from sender email or company name)

Return ONLY a valid JSON array. No explanation, no markdown, no extra text.
If none match, return [].

EMAILS:
{emails_text}"""

    response = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": prompt}],
        temperature=0,
    )
    raw = response.choices[0].message.content.strip()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        print(f"⚠️  LLM parse error: {raw}")
        return []


# ── Apollo ────────────────────────────────────────────────────────────────────

RECRUITER_KEYWORDS = ["recruiter", "talent", "hiring", "hr"]

def get_target_titles(job_role: str):
    role_lower = job_role.lower()
    if any(t in role_lower for t in ["ml", "machine learning", "mle"]):
        senior = "Senior Machine Learning Engineer"
    elif "data scientist" in role_lower:
        senior = "Senior Data Scientist"
    elif "data engineer" in role_lower:
        senior = "Senior Data Engineer"
    elif "software" in role_lower or "swe" in role_lower:
        senior = "Senior Software Engineer"
    else:
        senior = f"Senior {job_role}"
    return [senior, "CEO", "CTO", "Recruiter", "Talent Acquisition"]


def enrich_person(person_id):
    """Enrich a person to reveal their email."""
    url = "https://api.apollo.io/v1/people/match"
    headers = {"Content-Type": "application/json", "X-Api-Key": APOLLO_API_KEY}
    payload = {"id": person_id, "reveal_personal_emails": True}
    resp = requests.post(url, headers=headers, json=payload)
    if resp.status_code == 200:
        return resp.json().get("person", {})
    return {}

def search_apollo(company_name, domain, titles):
    search_url = "https://api.apollo.io/api/v1/mixed_people/api_search"
    headers = {"Content-Type": "application/json", "X-Api-Key": APOLLO_API_KEY}
    people = []
    seen_emails = set()

    print(f"   🔎 Searching Apollo for titles: {titles}")
    for title in titles:
        payload = {
            "q_organization_domains": domain,
            "person_titles": [title],
            "per_page": 2
        }
        resp = requests.post(search_url, headers=headers, json=payload)
        print(f"      {title}: {resp.status_code} - {len(resp.json().get('people', []))} people")
        if resp.status_code != 200:
            print(f"         ❌ Error: {resp.text[:200]}")
            continue

        for p in resp.json().get("people", []):
            # Enrich to get email
            person_id = p.get("id")
            enriched = enrich_person(person_id)
            email = enriched.get("email", "")

            print(f"         Person: {enriched.get('first_name', 'N/A')} at {enriched.get('organization', {}).get('name', company_name)} - Email: {email or 'NO EMAIL'}")
            if email and email not in seen_emails:
                seen_emails.add(email)
                people.append({
                    "name":         enriched.get("first_name", "there"),
                    "email":        email,
                    "title":        enriched.get("title", ""),
                    "is_recruiter": any(k in (enriched.get("title") or "").lower() for k in RECRUITER_KEYWORDS),
                })
    return people


# ── Send email ────────────────────────────────────────────────────────────────

def send_email(service, to, subject, body, attachment_path=None):
    if attachment_path:
        message = MIMEMultipart()
        message["to"] = to
        message["subject"] = subject
        message.attach(MIMEText(body, "plain"))

        # Attach file
        with open(attachment_path, "rb") as f:
            part = MIMEBase("application", "octet-stream")
            part.set_payload(f.read())
            encoders.encode_base64(part)
            part.add_header("Content-Disposition", f"attachment; filename={os.path.basename(attachment_path)}")
            message.attach(part)
    else:
        message = MIMEText(body)
        message["to"] = to
        message["subject"] = subject

    raw = base64.urlsafe_b64encode(message.as_bytes()).decode()
    service.users().messages().send(userId="me", body={"raw": raw}).execute()


# ── Pipeline ──────────────────────────────────────────────────────────────────

def run_pipeline(service, new_emails):
    print(f"\n📨 {len(new_emails)} new email(s) received — running pipeline...")

    applications = extract_applications(new_emails)
    print(f"   🤖 LLM found {len(applications)} application confirmation(s)")

    for app in applications:
        company = app.get("company_name", "Unknown")
        role    = app.get("job_role", "the role")
        domain  = app.get("domain", "")
        print(f"\n🏢 {company} — {role}")
        print(f"   🔍 Domain: {domain}")

        titles = get_target_titles(role)
        people = search_apollo(company, domain, titles)
        print(f"   Found {len(people)} people on Apollo")

        for person in people:
            template = TEMPLATE_RECRUITER if person["is_recruiter"] else TEMPLATE_EMPLOYEE
            body     = template.format(name=person["name"], role=role, company=company)

            # Better subject lines
            if role and role != "the role" and role != "Unknown":
                subject = f"Interest in {role} at {company} | CMU Grad"
            else:
                subject = f"Interest in AI/ML Opportunities at {company} | CMU Grad"
            print(f"   ✉️  {person['name']} ({person['email']}) — {person['title']}")
            try:
                # Attach resume for recruiters
                attachment = RESUME_PATH if person["is_recruiter"] else None
                send_email(service, person["email"], subject, body, attachment)
                print("      ✅ Sent" + (" (with resume)" if attachment else ""))
            except Exception as e:
                print(f"      ❌ Failed: {e}")


# ── Pub/Sub listener ──────────────────────────────────────────────────────────

def listen(service):
    subscriber    = pubsub_v1.SubscriberClient()
    subscription  = f"projects/{GCP_PROJECT}/subscriptions/{PUBSUB_SUB}"
    last_watch_at = time.time()

    print(f"\n👂 Listening on Pub/Sub subscription: {PUBSUB_SUB}")
    print("   Waiting for new emails... (Ctrl+C to stop)\n")

    while True:
        # Renew watch before it expires (every 6 days)
        if time.time() - last_watch_at > WATCH_RENEWAL_SECONDS:
            print("🔄 Renewing Gmail watch...")
            new_history_id = start_watch(service)
            save_history_id(new_history_id)
            last_watch_at = time.time()

        # Pull messages from Pub/Sub (short poll)
        response = subscriber.pull(
            request={"subscription": subscription, "max_messages": 10},
            timeout=30,
        )

        if not response.received_messages:
            continue  # nothing new, keep waiting

        ack_ids      = []
        new_history  = None

        for msg in response.received_messages:
            ack_ids.append(msg.ack_id)
            data = json.loads(msg.message.data.decode("utf-8"))
            new_history = data.get("historyId")

        # Ack so Pub/Sub doesn't re-deliver
        subscriber.acknowledge(
            request={"subscription": subscription, "ack_ids": ack_ids}
        )

        if new_history:
            old_history = load_history_id()
            if old_history:
                new_emails = fetch_new_emails(service, old_history)
                if new_emails:
                    run_pipeline(service, new_emails)
                else:
                    print("   (notification received — no new inbox messages)")
            save_history_id(new_history)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    print("🔐 Authenticating with Gmail...")
    service = get_gmail_service()

    # Start watch (or re-use existing historyId)
    existing = load_history_id()
    if not existing:
        print("📡 Starting Gmail watch...")
        history_id = start_watch(service)
        save_history_id(history_id)
    else:
        print(f"📡 Resuming from historyId: {existing}")
        # Renew watch anyway to be safe
        start_watch(service)

    listen(service)


if __name__ == "__main__":
    main()