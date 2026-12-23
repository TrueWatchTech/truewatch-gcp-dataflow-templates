"""Flex template entry point (FLEX_TEMPLATE_PYTHON_PY_FILE)."""
import logging

from truewatch_pubsub.pipeline import run

if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
