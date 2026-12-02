from processors.text_report import run_text_report
from processors.csv_summary import run_csv_summary





# allowed server-side operations
OPERATIONS = {
    "text_report": {
        "name": "text_report",
        "extension": ".txt",
        "description": "Text file statistics",
        "report_filename": "text_report.json",
        "handler": run_text_report
    },
    "csv_summary": {
        "name": "csv_summary",
        "extension": ".csv",
        "description": "CSV column summary",
        "report_filename": "csv_summary.json",
        "handler": run_csv_summary
    }
}



#CHECK
def get_operations_list():
    out = []
    for op in OPERATIONS.values():
        out.append({
            "name": op["name"],
            "extension": op["extension"],
            "description": op["description"]
        })
    return out