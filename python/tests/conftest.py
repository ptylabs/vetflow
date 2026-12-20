"""Shared setup for the Python tests."""

import os

# Master keys go in files next to the test stores, never in the OS keyring
# of the machine running the tests.
os.environ["VETFLOW_KEYRING"] = "off"
