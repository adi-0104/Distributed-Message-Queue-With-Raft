import glob
import os

import pytest


def remove_state_files():
    for path in glob.glob("node_*_state.json"):
        os.remove(path)


@pytest.fixture(autouse=True)
def clean_state_files():
    # The provided test_utils does not delete persisted Raft state between tests,
    # so every test would otherwise start from the previous test's log.
    remove_state_files()
    yield
    remove_state_files()
