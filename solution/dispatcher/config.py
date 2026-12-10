# Loads campaign configuration and lead CSVs from the fixtures folder.
from __future__ import annotations

import csv
import json
import os
from dataclasses import dataclass

from .rules import Window


@dataclass
class Config:
    raw: dict
    tenants: dict            # tenant_id -> max_concurrent_calls
    campaigns: dict          # campaign_id -> campaign dict
    windows: dict            # campaign_id -> effective Window
    retry_policy: dict
    webhook_secret: str
    leads: list              # dicts: campaign_id, lead_id, tenant_id, phone, max_attempts


def load(campaigns_path: str) -> Config:
    with open(campaigns_path) as f:
        raw = json.load(f)
    base = os.path.dirname(os.path.abspath(campaigns_path))
    tenants = {t["tenant_id"]: t["max_concurrent_calls"] for t in raw["tenants"]}
    campaigns = {c["campaign_id"]: c for c in raw["campaigns"]}
    windows = {cid: Window.effective(c["window"], raw["regulatory_window"])
               for cid, c in campaigns.items()}
    leads = []
    for cid, c in campaigns.items():
        with open(os.path.join(base, c["leads_file"]), newline="") as f:
            for row in csv.DictReader(f):
                leads.append({"campaign_id": cid, "lead_id": row["lead_id"].strip(),
                              "tenant_id": c["tenant_id"], "phone": row["phone"].strip(),
                              "max_attempts": c["max_attempts"]})
    return Config(raw, tenants, campaigns, windows, raw["retry_policy"],
                  raw["webhook_secret"], leads)
