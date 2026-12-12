import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

REPO_ROOT = Path(os.getenv("REPO_ROOT", Path(__file__).resolve().parent.parent))

from big_data_analytics.config import *

NEAR_WINDOW_HOURS = 6

DEVICE_COLUMNS = ["DeviceType", "id_30", "id_31", "DeviceInfo", "id_33"]
LOGIN_SCENARIOS = {
    "NORMAL_LOGIN": ["LOGIN_SUCCESS"],
    "SINGLE_FAILURE": ["LOGIN_FAILED", "LOGIN_SUCCESS"],
    "MULTIPLE_FAILURES": [
        "LOGIN_FAILED",
        "LOGIN_FAILED",
        "LOGIN_FAILED",
        "LOGIN_SUCCESS",
    ],
    "MULTIPLE_LOGINS": ["LOGIN_SUCCESS", "LOGIN_SUCCESS"],
}
COLS = [
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
]
