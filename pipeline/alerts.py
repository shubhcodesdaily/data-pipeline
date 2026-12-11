import os
import smtplib
import socket
from email.message import EmailMessage

from dotenv import load_dotenv


def send_alert(subject, body):
    """Email an alert. Returns True if sent, False otherwise.

    Never raises: a broken alert must not hide the failure it is reporting.
    """
    load_dotenv()
    host = os.getenv("ALERT_SMTP_HOST", "smtp.gmail.com")
    port = int(os.getenv("ALERT_SMTP_PORT", "465"))
    sender = os.getenv("ALERT_EMAIL_FROM")
    password = os.getenv("ALERT_EMAIL_PASSWORD")
    recipient = os.getenv("ALERT_EMAIL_TO") or sender

    if not sender or not password:
        print(f"[alert] email not configured, would have sent: {subject}")
        return False

    msg = EmailMessage()
    msg["Subject"] = f"[data-pipeline] {subject}"
    msg["From"] = sender
    msg["To"] = recipient
    msg.set_content(f"{body}\n\nSent from: {socket.gethostname()}")

    try:
        with smtplib.SMTP_SSL(host, port, timeout=30) as smtp:
            smtp.login(sender, password)
            smtp.send_message(msg)
        print(f"[alert] sent: {subject}")
        return True
    except Exception as exc:  # report, never crash the pipeline
        print(f"[alert] FAILED to send '{subject}': {exc}")
        return False


if __name__ == "__main__":
    ok = send_alert("Test alert", "If you can read this, pipeline alerts work.")
    raise SystemExit(0 if ok else 1)