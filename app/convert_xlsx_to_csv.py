from pathlib import Path
import pandas as pd


BASE_DIR = Path(__file__).resolve().parents[1]

input_path = BASE_DIR / "data" / "raw" / "Online Retail.xlsx"
output_path = BASE_DIR / "data" / "processed" / "online_retail.csv"

print("Lecture du fichier Excel...")
print(f"Fichier source : {input_path}")

df = pd.read_excel(input_path)

print("Conversion en CSV...")
df.to_csv(output_path, index=False, encoding="utf-8")

print("Conversion terminée.")
print(f"Nombre de lignes : {len(df)}")
print(f"Nombre de colonnes : {len(df.columns)}")
print(f"Fichier CSV généré : {output_path}")