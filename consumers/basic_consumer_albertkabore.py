# consumers/basic_consumer_albertkabore.py
"""
basic_consumer_albertkabore.py

Read a log file as it is being written (tail -f style).
- Compatible with the class example (plain-text lines).
- Also supports JSON lines from my custom P1 producer:
  {"seq","patient_id","hr","steps","gait_score","ts"}

Alert rules (if JSON is detected):
  - Tachycardia: hr > 120
  - Fall-risk gait: gait_score < 0.40
  - Step surge: steps > 12
"""

#####################################
# Import Modules
#####################################

# Python Standard Library
import os
import time
import json

# From local utils (same as the reference)
from utils.utils_logger import logger, get_log_file_path

#####################################
# Helpers
#####################################

SPECIAL_TEXT = "I just loved a movie! It was funny."  # example’s special pattern

def try_parse_json(line: str):
    """Return dict if line is JSON; otherwise None."""
    line = line.strip()
    if not (line.startswith("{") and line.endswith("}")):
        return None
    try:
        return json.loads(line)
    except json.JSONDecodeError:
        return None

def alert(msg: str) -> None:
    print(msg)
    logger.warning(msg)

#####################################
# Define a function to process a single message stream
#####################################

def process_message(log_file: str) -> None:
    """
    Read a log file and process each message.

    Args:
        log_file (str): The path to the log file to read.
    """
    with open(log_file, "r", encoding="utf-8") as file:
        # Move to the end of the file
        file.seek(0, os.SEEK_END)
        print(f"Consumer is ready and waiting for new log messages...\nTailing: {log_file}")

        # Keep the consumer running forever
        while True:
            line = file.readline()

            # If the line is empty, wait for a new log entry
            if not line:
                time.sleep(1)
                continue

            # We got a new log entry!
            message = line.strip()
            print(f"Consumed log message: {message}")

            # --- 1) JSON path (custom producer messages) ---
            evt = try_parse_json(message)
            if evt is not None:
                hr = evt.get("hr")
                gait = evt.get("gait_score")
                steps = evt.get("steps")
                pid = evt.get("patient_id")
                ts = evt.get("ts")

                if isinstance(hr, int) and hr > 120:
                    alert(f"ALERT Tachycardia: patient={pid} hr={hr} ts={ts}")
                if isinstance(gait, float) and gait < 0.40:
                    alert(f"ALERT Low gait_score: patient={pid} gait_score={gait} ts={ts}")
                if isinstance(steps, int) and steps > 12:
                    alert(f"ALERT Step surge: patient={pid} steps={steps} ts={ts}")

                # Continue to next line
                continue

            # --- 2) Plain-text path (matches the reference example) ---
            if SPECIAL_TEXT in message:
                alert(f"ALERT: The special message was found! \n{message}")

#####################################
# Define main function for this script.
#####################################

def main() -> None:
    """Main entry point."""
    logger.info("START...")

    # Allow override to point to a custom JSONL stream file:
    #   Windows PowerShell example:
    #   $env:P1_LOG_FILE = "logs\\p1_albert_stream.jsonl"
    log_file_path = os.getenv("P1_LOG_FILE") or get_log_file_path()
    logger.info(f"Reading file located at {log_file_path}.")

    try:
        process_message(log_file_path)
    except KeyboardInterrupt:
        print("User stopped the process.")
    finally:
        logger.info("END.....")

#####################################
# Conditional Execution
#####################################

if __name__ == "__main__":
    main()
