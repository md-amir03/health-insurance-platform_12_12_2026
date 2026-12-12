"""Create deterministic, fictional health insurance input data."""

import json
import random
from datetime import date, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DATA = PROJECT_ROOT / "data" / "raw"
START_DATE = date(2025, 1, 1)


def write_json_lines(name: str, rows: list[dict[str, object]]) -> None:
    """Write one JSON record per line so Spark can read the file directly."""
    path = RAW_DATA / f"{name}.jsonl"
    with path.open("w", encoding="utf-8") as output_file:
        for row in rows:
            output_file.write(json.dumps(row) + "\n")


def make_sample_data() -> dict[str, int]:
    """Generate at least 200 rows for each input source."""
    randomizer = random.Random(42)
    members = []
    for number in range(1, 251):
        members.append(
            {
                "member_id": f"M{number:04d}",
                "first_name": f"Member{number}",
                "last_name": f"Example{number}",
                "dob": f"{1960 + number % 40:04d}-{1 + number % 12:02d}-{1 + number % 27:02d}",
                "gender": ["F", "M", "X"][number % 3],
                "plan_id": f"P{101 + number % 5}",
                "effective_date": "2025-01-01",
            }
        )

    providers = []
    specialties = ["Cardiology", "Family Medicine", "Orthopedics", "Pediatrics"]
    for number in range(1, 251):
        providers.append(
            {
                "provider_id": f"PR{number:04d}",
                "provider_name": f"Example Provider {number}",
                "speciality": specialties[number % len(specialties)],
                "network_status": "IN_NETWORK" if number % 5 else "OUT_OF_NETWORK",
            }
        )

    claims = []
    # These 25 claims create an intentional seven-day fraud example for M0001.
    for number in range(1, 26):
        claim_day = START_DATE + timedelta(days=180 + number % 3)
        claims.append(
            {
                "claim_id": f"C{number:05d}",
                "member_id": "M0001",
                "provider_id": f"PR{number:04d}",
                "service_date": claim_day.isoformat(),
                "diagnosis_code": "I10",
                "procedure_code": "99213",
                "claim_amount": 1200.0,
                "paid_amount": 1000.0,
                "diagnoses": [{"code": "I10", "description": "Hypertension"}],
            }
        )

    for number in range(26, 626):
        member_number = 1 + (number * 7) % len(members)
        provider_number = 1 + (number * 11) % len(providers)
        amount = float(randomizer.randint(100, 8000))
        if number % 113 == 0:
            amount = 60000.0
        claims.append(
            {
                "claim_id": f"C{number:05d}",
                "member_id": f"M{member_number:04d}",
                "provider_id": f"PR{provider_number:04d}",
                "service_date": (START_DATE + timedelta(days=number % 365)).isoformat(),
                "diagnosis_code": "I10" if number % 2 else "E11",
                "procedure_code": "99213" if number % 2 else "80053",
                "claim_amount": amount,
                "paid_amount": round(amount * 0.85, 2),
                "diagnoses": [
                    {
                        "code": "I10" if number % 2 else "E11",
                        "description": "Hypertension" if number % 2 else "Type 2 diabetes",
                    }
                ],
            }
        )

    # Include duplicate and invalid examples so deduplication and quality checks run.
    claims.append(claims[100].copy())
    invalid_claim = claims[101].copy()
    invalid_claim["claim_id"] = "C_INVALID_MEMBER"
    invalid_claim["member_id"] = "M9999"
    claims.append(invalid_claim)

    pharmacy = []
    drugs = ["Metformin", "Atorvastatin", "Lisinopril", "Amoxicillin"]
    for number in range(1, 351):
        amount = round(randomizer.uniform(10, 300), 2)
        pharmacy.append(
            {
                "rx_claim_id": f"RX{number:05d}",
                "member_id": f"M{1 + number % len(members):04d}",
                "claim_date": (START_DATE + timedelta(days=number % 365)).isoformat(),
                "ndc_code": f"{123450 + number:06d}",
                "drug_name": drugs[number % len(drugs)],
                "claim_amount": amount,
                "paid_amount": round(amount * 0.9, 2),
            }
        )

    eligibility = [
        {
            "member_id": member["member_id"],
            "coverage_start": "2025-01-01",
            "coverage_end": "2025-12-31",
            "status": "ACTIVE" if number % 20 else "PENDING",
        }
        for number, member in enumerate(members, start=1)
    ]

    authorizations = []
    for number in range(1, 221):
        authorizations.append(
            {
                "authorization_id": f"A{number:05d}",
                "member_id": f"M{1 + number % len(members):04d}",
                "provider_id": f"PR{1 + number % len(providers):04d}",
                "service_date": (START_DATE + timedelta(days=number % 365)).isoformat(),
                "service_code": "99213" if number % 2 else "80053",
                "status": ["APPROVED", "PENDING", "DENIED"][number % 3],
            }
        )

    premium_billing = []
    for number, member in enumerate(members, start=1):
        for month in range(1, 2):
            premium = float(300 + number % 150)
            premium_billing.append(
                {
                    "invoice_id": f"INV{number:05d}-{month:02d}",
                    "member_id": member["member_id"],
                    "billing_month": f"2025-{month:02d}",
                    "premium_amount": premium,
                    "paid_amount": round(premium * (0.95 if number % 10 else 0.5), 2),
                }
            )
    # Add more months to give the financial report meaningful monthly rows.
    for number in range(251, 501):
        member = members[(number - 251) % len(members)]
        month = 1 + (number % 12)
        premium = float(300 + number % 150)
        premium_billing.append(
            {
                "invoice_id": f"INV{number:05d}-{month:02d}",
                "member_id": member["member_id"],
                "billing_month": f"2025-{month:02d}",
                "premium_amount": premium,
                "paid_amount": round(premium * (0.95 if number % 10 else 0.5), 2),
            }
        )

    notes = []
    for number in range(1, 221):
        notes.append(
            {
                "claim_id": f"C{number:05d}",
                "note": (
                    "Patient admitted for hypertension treatment."
                    if number % 2
                    else "Follow-up visit; medication reviewed."
                ),
            }
        )

    all_sources = {
        "members": members,
        "providers": providers,
        "claims": claims,
        "pharmacy_claims": pharmacy,
        "eligibility": eligibility,
        "authorizations": authorizations,
        "premium_billing": premium_billing,
        "claim_notes": notes,
    }
    RAW_DATA.mkdir(parents=True, exist_ok=True)
    for name, rows in all_sources.items():
        write_json_lines(name, rows)

    return {name: len(rows) for name, rows in all_sources.items()}


if __name__ == "__main__":
    for source_name, row_count in make_sample_data().items():
        print(f"{source_name}: {row_count} rows")
