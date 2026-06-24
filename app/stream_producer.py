import time
from pathlib import Path

import pandas as pd


BASE_DIR = Path("/data")
SOURCE_FILE = BASE_DIR / "processed" / "online_retail.csv"
STREAM_INPUT_DIR = BASE_DIR / "stream" / "input"

BATCH_SIZE_INVOICES = 50
SLEEP_SECONDS = 8


def clean_stream_directory():
    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)

    for file in STREAM_INPUT_DIR.glob("*.csv"):
        file.unlink()

    for file in STREAM_INPUT_DIR.glob("*.tmp"):
        file.unlink()


def main():
    print("=== Producteur temps réel simulé ===")
    print(f"Source : {SOURCE_FILE}")
    print(f"Dossier cible : {STREAM_INPUT_DIR}")

    clean_stream_directory()

    df = pd.read_csv(SOURCE_FILE)

    required_columns = [
        "InvoiceNo",
        "StockCode",
        "Description",
        "Quantity",
        "InvoiceDate",
        "UnitPrice",
        "CustomerID",
        "Country"
    ]

    df = df[required_columns]

    # On garde uniquement les transactions valides pour la simulation live
    df = df.dropna(subset=["InvoiceNo", "StockCode", "Description", "InvoiceDate", "UnitPrice", "Country"])
    df = df[df["Quantity"] > 0]
    df = df[df["UnitPrice"] > 0]
    df = df[~df["InvoiceNo"].astype(str).str.startswith("C")]

    invoice_numbers = df["InvoiceNo"].drop_duplicates().tolist()

    print(f"Nombre de factures disponibles : {len(invoice_numbers)}")

    batch_id = 1

    for i in range(0, len(invoice_numbers), BATCH_SIZE_INVOICES):
        current_invoices = invoice_numbers[i:i + BATCH_SIZE_INVOICES]
        batch_df = df[df["InvoiceNo"].isin(current_invoices)]

        tmp_file = STREAM_INPUT_DIR / f"batch_{batch_id:04d}.tmp"
        final_file = STREAM_INPUT_DIR / f"batch_{batch_id:04d}.csv"

        batch_df.to_csv(
            tmp_file,
            index=False,
            sep=";",
            quotechar='"'
        )

        tmp_file.rename(final_file)

        print(
            f"Batch {batch_id:04d} envoyé : "
            f"{len(batch_df)} lignes, {len(current_invoices)} factures"
        )

        batch_id += 1
        time.sleep(SLEEP_SECONDS)

    print("Simulation terminée.")


if __name__ == "__main__":
    main()