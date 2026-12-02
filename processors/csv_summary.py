import csv
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from processors.text_report import ProcessError


def to_number(text):
    if "_" in text:
        return None
    try:
        d = Decimal(text)
        if not d.is_finite():
            return None
        return d
    except InvalidOperation:
        return None


def run_csv_summary(filepath):
    try:
        with open(filepath, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)

            # grab first non-empty record as header
            headers = None
            for row in reader:
                if not row:
                    continue
                headers = [c.strip() for c in row]
                break

            if not headers:
                raise ProcessError("INVALID_CSV", "CSV has no header row.")

            seen = set()
            for col in headers:
                if col == "":
                    raise ProcessError("INVALID_CSV", "Empty column name in header.")
                if col in seen:
                    raise ProcessError("INVALID_CSV", f"Duplicate column name: {col}")
                seen.add(col)

            col_count = len(headers)
            col_data = [[] for _ in range(col_count)]
            data_rows = 0

            for line_no, row in enumerate(reader, start=2):
                # skip completely blank lines, keep delimiter-only rows
                if not row:
                    continue

                if len(row) != col_count:
                    raise ProcessError("INVALID_CSV", f"Row {line_no} has {len(row)} fields, expected {col_count}.")

                data_rows += 1
                for i, cell in enumerate(row):
                    val = cell.strip()
                    if val != "":
                        col_data[i].append(val)

    except UnicodeDecodeError:
        raise ProcessError("INVALID_CSV", "File is not valid UTF-8.")
    except csv.Error as e:
        raise ProcessError("INVALID_CSV", f"Malformed CSV: {e}")
    except OSError as e:
        raise ProcessError("FILE_READ_ERROR", f"Failed to read file: {e}")

    columns = []
    for i, name in enumerate(headers):
        vals = col_data[i]
        if len(vals) == 0:
            columns.append({"name": name, "non_empty_count": 0})
            continue

        nums = []
        is_numeric = True
        for v in vals:
            n = to_number(v)
            if n is None:
                is_numeric = False
                break
            nums.append(n)

        if is_numeric:
            avg = (sum(nums, Decimal("0")) / Decimal(len(nums))).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            columns.append({
                "name": name,
                "value_count": len(nums),
                "min": float(min(nums)),
                "max": float(max(nums)),
                "mean": float(avg)
            })
        else:
            columns.append({"name": name, "non_empty_count": len(vals)})

    return {
        "data_row_count": data_rows,
        "columns": columns
    }