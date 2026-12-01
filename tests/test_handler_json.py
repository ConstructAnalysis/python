import json

import numpy as np
import pandas as pd
import pytest

from handler_json import Handler


# detect_request_type

def test_detect_full_analysis(handler):
    assert handler.detect_request_type({"action": "FULL_ANALYSIS"}) == "analysis"


def test_detect_predict(handler):
    assert handler.detect_request_type({"action": "PREDICT"}) == "predict"


def test_detect_train(handler):
    assert handler.detect_request_type({"action": "TRAIN"}) == "train"


def test_detect_by_data_key(handler):
    assert handler.detect_request_type({"data": []}) == "analysis"


def test_detect_by_platform_and_costs(handler):
    assert handler.detect_request_type(
        {"platform": "VK", "planned_costs": 100}
    ) == "predict"


def test_detect_unknown_raises(handler):
    with pytest.raises(ValueError):
        handler.detect_request_type({"foo": "bar"})


# анализ

def test_load_analysis_data_str(handler, analysis_payload):
    df = handler.load_analysis_data(json.dumps(analysis_payload))
    assert len(df) == 4
    assert handler.metadata["n_records"] == 4
    assert set(handler.metadata["platforms"]) == {"VK", "TV"}
    assert df["month"].is_monotonic_increasing


def test_load_analysis_data_dict(handler, analysis_payload):
    df = handler.load_analysis_data(analysis_payload)
    assert len(df) == 4


def test_correlation_short_series_returns_none(handler):
    df = pd.DataFrame({"costs": [10], "sales": [1]})
    assert handler.calculate_correlation(df) is None


def test_correlation_perfect(handler):
    df = pd.DataFrame({"costs": [1, 2, 3], "sales": [2, 4, 6]})
    assert handler.calculate_correlation(df) == 1.0


def test_prepare_scatter_sorted(handler):
    df = pd.DataFrame({"costs": [3, 1, 2], "sales": [30, 10, 20]})
    assert handler.prepare_scatter_data(df) == [[1, 2, 3], [10, 20, 30]]


def test_prepare_time_series_format(handler):
    df = pd.DataFrame({
        "month": pd.to_datetime(["2024-02-01", "2024-01-01"]),
        "costs": [200, 100],
        "sales": [20, 10],
    })
    dates, values = handler.prepare_time_series_costs(df)
    assert dates == ["2024-01-01", "2024-02-01"]
    assert values == [100, 200]


def test_generate_analysis_response_structure(handler, analysis_payload):
    resp = handler.generate_analysis_response(analysis_payload)
    assert resp["request_id"] == "req-1"
    assert resp["user_id"] == "user-1"
    assert resp["action"] == "ANALYSIS"
    assert resp["status"] == "SUCCESS"

    platforms = {p["platform"] for p in resp["data"]["platforms_analysis"]}
    assert platforms == {"VK", "TV"}
    for p in resp["data"]["platforms_analysis"]:
        assert set(p["visualization_data"]) == {
            "scatter_plot", "time_series_costs", "time_series_sales"
        }
    assert resp["data"]["all_data_analysis"]["scope"] == "all_platforms"


# предсказание

def test_predict_no_model_raises(handler_no_model):
    with pytest.raises(ValueError, match="Модель не загружена"):
        handler_no_model.process_predict_request(
            {"platform": "VK", "planned_costs": 100}
        )


def test_predict_response_contract(handler, predict_payload):
    resp = handler.process_predict_request(predict_payload)
    assert resp["action"] == "PREDICTION"
    assert resp["status"] == "SUCCESS"
    assert isinstance(resp["predicted_sales"], float)
    assert np.isfinite(resp["predicted_sales"])
    assert resp["platform"] == "VK"
    assert resp["planned_costs"] == 500
    assert resp["request_id"] == "req-2"


def test_predict_matches_manual_model_call(handler, predict_payload):
    """Handler должен подать в модель ровно {'platform','costs'} и округлить ответ."""
    expected_df = pd.DataFrame([{"platform": "VK", "costs": 500}])
    expected = round(float(handler.model.predict(expected_df)[0]), 2)

    resp = handler.process_predict_request(predict_payload)
    assert resp["predicted_sales"] == expected


def test_predict_unknown_platform_does_not_crash(handler):
    # handle_unknown='ignore' — неизвестная платформа не роняет, даёт нулевой one-hot
    resp = handler.process_predict_request(
        {"platform": "UNKNOWN", "planned_costs": 100}
    )
    assert resp["status"] == "SUCCESS"
    assert np.isfinite(resp["predicted_sales"])


# дообучение

def test_train_returns_zero(handler, train_payload):
    assert handler.process_train_request(train_payload) == 0


def test_train_updates_model_weights(handler, train_payload):
    regressor = handler.model.named_steps["regressor"]
    # Запоминаем веса ДО обучения
    before_coef = regressor.coef_.copy()
    handler.process_train_request(train_payload)
    # Веса ПОСЛЕ обучения
    after_coef = handler.model.named_steps["regressor"].coef_
    # Проверяем, что веса изменились (модель обновилась)
    assert not np.array_equal(before_coef, after_coef)


def test_train_updates_tmp_copy_not_original(handler, model_copy, real_model_path, train_payload):
    original_bytes = real_model_path.read_bytes()
    handler.process_train_request(train_payload)
    # оригинал в model/ не тронут
    assert real_model_path.read_bytes() == original_bytes
    # а копия в tmp_path — изменилась
    assert model_copy.read_bytes() != original_bytes


def test_train_then_predict_still_works(handler, train_payload, predict_payload):
    handler.process_train_request(train_payload)
    resp = handler.process_predict_request(predict_payload)
    assert resp["status"] == "SUCCESS"
    assert np.isfinite(resp["predicted_sales"])


# диспетчеризация

def test_process_request_dispatch_analysis(handler, analysis_payload):
    resp = handler.process_request(analysis_payload)
    assert resp["status"] == "SUCCESS"
    assert resp["action"] == "ANALYSIS"


def test_process_request_dispatch_predict(handler, predict_payload):
    resp = handler.process_request(predict_payload)
    assert resp["action"] == "PREDICTION"


def test_process_request_accepts_json_string(handler, analysis_payload):
    resp = handler.process_request(json.dumps(analysis_payload))
    assert resp["status"] == "SUCCESS"


def test_process_request_error_returns_error_response(handler):
    resp = handler.process_request({"request_id": "x", "action": "UNKNOWN"})
    assert resp["status"] == "ERROR"
    assert resp["action"] == "ERROR"
    assert resp["request_id"] == "x"


def test_process_request_bad_json(handler):
    resp = handler.process_request("{not valid json}")
    assert resp["status"] == "ERROR"