# producers/basic_producer_albertkabore.py
"""
basic_producer_albertkabore.py

Generate streaming buzz messages using a Python generator.
Follows the class pattern (uses utils.utils_logger.logger and .env).
Occasionally emits the exact special message used in the example consumer:
"I just loved a movie! It was funny."
"""

#####################################
# Import Modules
#####################################

# Python Standard Library
import os
import random
import time

# External packages
from dotenv import load_dotenv

# Local utils
from utils.utils_logger import logger

#####################################
# Load Environment Variables
#####################################

load_dotenv()

#####################################
# Getter for .env config
#####################################

def get_message_interval() -> int:
    """
    Fetch message interval (seconds) from environment or use default.
    """
    return_value: str = os.getenv("MESSAGE_INTERVAL_SECONDS", "3")
    interval: int = int(return_value)
    logger.info(f"Messages will be sent every {interval} seconds.")
    return interval


#####################################
# Global word banks (customized a bit)
#####################################

ADJECTIVES: list = [
    "amazing", "funny", "boring", "exciting", "weird",
    "insightful", "surprising", "helpful"
]
ACTIONS: list = [
    "found", "saw", "tried", "shared", "loved",
    "tested", "explored", "learned"
]
TOPICS: list = [
    "a movie", "a meme", "an app", "a trick", "a story",
    "a dashboard", "a dataset", "a streaming demo"
]

SPECIAL_MESSAGE = "I just loved a movie! It was funny."  # matches class example


#####################################
# Generator
#####################################

def generate_messages():
    """
    Yield one buzz message at a time forever.
    Occasionally emit the SPECIAL_MESSAGE so consumers can alert on it.
    """
    while True:
        # ~1 in 15 messages will be the special one (tunable)
        if random.randint(1, 15) == 1:
            yield SPECIAL_MESSAGE
        else:
            adjective = random.choice(ADJECTIVES)
            action = random.choice(ACTIONS)
            topic = random.choice(TOPICS)
            yield f"I just {action} {topic}! It was {adjective}."


#####################################
# Main
#####################################

def main() -> None:
    """
    Main entry point for this producer.
    """
    logger.info("START producer...")
    logger.info("Hit CTRL c (or CMD c) to close.")

    interval_secs: int = get_message_interval()

    try:
        for message in generate_messages():
            logger.info(message)
            time.sleep(interval_secs)
    except KeyboardInterrupt:
        print("User stopped the producer.")
    finally:
        logger.info("NOTE: See the `logs` folder for output.")
        logger.info("END producer.....")


#####################################
# Conditional Execution
#####################################

if __name__ == "__main__":
    main()
