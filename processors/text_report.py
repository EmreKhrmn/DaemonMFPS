class ProcessError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


def run_text_report(filepath):
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read()
    except UnicodeDecodeError:
        raise ProcessError("INVALID_TEXT", "File is not valid UTF-8 text.")
    except OSError as e:
        raise ProcessError("FILE_READ_ERROR", f"Failed to read file: {e}")

    return {
        "character_count": len(content),
        "word_count": len(content.split()),
        "line_count": len(content.splitlines())
    }