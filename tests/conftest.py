import shutil
from pathlib import Path

import pytest

from handler_json import Handler


PROJECT_ROOT = Path(__file__).resolve().parent.parent
REAL_MODEL_PATH = PROJECT_ROOT / "model" / "sales_model_pickle.pkl"


@pytest.fixture(scope="session")
def real_model_path():
    if not REAL_MODEL_PATH.exists():
        pytest.skip(f"Модель не найдена: {REAL_MODEL_PATH}")
    return REAL_MODEL_PATH


@pytest.fixture
def model_copy(tmp_path, real_model_path):
    """Копия реального pickle в tmp_path — оригинал гарантированно не меняется."""
    dst = tmp_path / "sales_model_pickle.pkl"
    shutil.copy(real_model_path, dst)
    return dst


@pytest.fixture
def handler(model_copy):
    return Handler(model_path=str(model_copy))


@pytest.fixture
def handler_no_model():
    return Handler(model_path=None)


@pytest.fixture
def analysis_payload():
    # Платформы должны быть из categories_ модели:
    # NEWSPAPER, TV, PROMOTIONAL, VK
    return {
        "request_id": "req-1",
        "user_id": "user-1",
        "action": "FULL_ANALYSIS",
        "data": [
            {"platform": "VK", "month": "2024-01-01", "costs": 100, "sales": 10},
            {"platform": "VK", "month": "2024-02-01", "costs": 200, "sales": 22},
            {"platform": "TV", "month": "2024-01-01", "costs": 150, "sales": 15},
            {"platform": "TV", "month": "2024-02-01", "costs": 250, "sales": 26},
        ],
    }


@pytest.fixture
def predict_payload():
    return {
        "request_id": "req-2",
        "action": "PREDICT",
        "platform": "VK",
        "planned_costs": 500,
    }


@pytest.fixture
def train_payload():
    return {
        "request_id": "req-3",
        "action": "TRAIN",
        "data": [
            {"platform": "VK", "month": "2024-03-01", "costs": 300, "sales": 31},
            {"platform": "TV", "month": "2024-03-01", "costs": 350, "sales": 40},
        ],
    }