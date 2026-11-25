
from pathlib import Path
import pandas as pd

folder = Path("data/agor")

schemas = {}

for file in folder.glob("*.csv"):
    columns = pd.read_csv(file, nrows=0, encoding="cp1252").columns.tolist()
    schemas[file.stem] = set(columns)

# Rows = column names, Columns = snapshots
all_columns = sorted(set.union(*schemas.values()))

report = pd.DataFrame({
    snapshot: [
        "Present" if col in columns else "Absent"
        for col in all_columns
    ]
    for snapshot, columns in schemas.items()
}, index=all_columns)

report.index.name = "column_name"

report.to_csv("schema_comparison.csv", encoding="utf-8")
print(report)