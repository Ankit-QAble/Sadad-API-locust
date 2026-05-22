import csv
import json
import os
import threading
import time
from locust import HttpUser, task, between, events
from locust.exception import StopUser

API_PATH = "/api-v6/load-test/trigger-invoice-payment"
AUTH_TOKEN = "00214e03552d25746c06e450519e9fd15f0831ecc01110a42cf19ea315fb4ec4"

GUEST_USER_ID = 4
TRANSACTION_MODE_ID = 1
CREDIT_CARD_PAYMENT_MODE_ID = 2
CELLNO = "974-58361234"

BASE_DIR      = os.path.dirname(__file__)
RESPONSE_CSV  = os.path.join(BASE_DIR, "responses.csv")
RESPONSE_JSON = os.path.join(BASE_DIR, "responses.json")

_rows        = []
_index       = 0
_lock        = threading.Lock()
_environment = None
_csv_writer  = None
_csv_file    = None
_json_records = []


@events.init.add_listener
def on_init(environment, **kwargs):
    global _rows, _index, _environment, _csv_writer, _csv_file

    _environment = environment

    csv_path = os.path.join(BASE_DIR, "datasheet.csv")
    with open(csv_path, newline="") as f:
        _rows = [
            {"receiverid": r["receiverid"].strip(), "amount": r["amount"].strip()}
            for r in csv.DictReader(f)
        ]
    if not _rows:
        raise RuntimeError("datasheet.csv is empty")

    _index = 0
    print(f"[locust] Loaded {len(_rows)} row(s) from datasheet.csv")
    print(f"[locust] Total requests to fire: {len(_rows)}")
    print(f"[locust] Set Users & Spawn Rate from the Locust UI, then click Start.")

    _csv_file = open(RESPONSE_CSV, "w", newline="", buffering=1)
    _csv_writer = csv.writer(_csv_file)
    _csv_writer.writerow(["timestamp", "receiverid", "amount", "status_code", "response_time_ms", "response_body"])


@events.quitting.add_listener
def on_quit(environment, **kwargs):
    if _csv_file and not _csv_file.closed:
        _csv_file.flush()
        _csv_file.close()

    with open(RESPONSE_JSON, "w") as f:
        json.dump(_json_records, f, indent=2)

    print(f"[locust] Done. {len(_json_records)} response(s) saved.")
    print(f"         CSV  → {RESPONSE_CSV}")
    print(f"         JSON → {RESPONSE_JSON}")


def claim_row():
    """Thread-safe: returns the next unprocessed row, or None when all are done."""
    global _index
    with _lock:
        if _index >= len(_rows):
            return None
        row = _rows[_index]
        _index += 1
        return row


def save_response(record: dict):
    with _lock:
        _csv_writer.writerow([
            record["timestamp"],
            record["receiverid"],
            record["amount"],
            record["status_code"],
            record["response_time_ms"],
            record["response_body"],
        ])
        _csv_file.flush()
        _json_records.append(record)


class InvoicePaymentUser(HttpUser):
    host = "https://aks-kafka-producer-sna.sadad.qa"
    wait_time = between(0, 0)  # fire requests as fast as possible

    def on_start(self):
        self.client.headers.update({
            "Content-Type": "application/json",
            "Authorization": AUTH_TOKEN,
        })

    @task
    def trigger_invoice_payment(self):
        row = claim_row()

        # No more rows left — stop this user; last user also stops the test
        if row is None:
            if _environment and _environment.runner:
                _environment.runner.quit()
            raise StopUser()

        payload = {
            "invoice_sender_id": row["receiverid"],
            "guest_user_id": GUEST_USER_ID,
            "amount": row["amount"],
            "transaction_mode_id": TRANSACTION_MODE_ID,
            "credit_card_payment_mode_id": CREDIT_CARD_PAYMENT_MODE_ID,
            "cellno": CELLNO,
        }

        with self.client.post(API_PATH, json=payload, catch_response=True) as resp:
            response_time = resp.elapsed.total_seconds() * 1000
            body = resp.text

            record = {
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "receiverid": row["receiverid"],
                "amount": row["amount"],
                "status_code": resp.status_code,
                "response_time_ms": round(response_time),
                "response_body": body,
            }
            save_response(record)

            print(f"[response] receiverid={row['receiverid']} amount={row['amount']} "
                  f"status={resp.status_code} time={round(response_time)}ms body={body}")

            if resp.status_code >= 400:
                resp.failure(f"HTTP {resp.status_code}: {body}")
            else:
                resp.success()
