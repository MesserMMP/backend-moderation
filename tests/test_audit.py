import json
from datetime import datetime

import pytest

from services import audit


def test_predict_audit(client, payload, tmp_path, monkeypatch):
    path = tmp_path / "logs" / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_FILE", path)
    for count in (0, 1):
        payload["images_qty"] = count
        assert client.post("/predict", json=payload).status_code == 200
    entries = [json.loads(line) for line in path.read_text().splitlines()]
    assert [row["result"] for row in entries] == [True, False]
    for row in entries:
        assert row["item_id"] == payload["item_id"]
        assert row["endpoint"] == "/predict"
        assert datetime.fromisoformat(row["timestamp"]).utcoffset() is not None


def test_audit_error_does_not_change_prediction(client, payload, tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(audit, "AUDIT_FILE", tmp_path)  # Запись в каталог вызовет OSError.
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.json() is True
    assert "Could not write prediction audit" in caplog.text


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_audit(api, item_id, tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_FILE", path)
    key = await item_id(True, 0)
    response = await api.post("/simple_predict", params={"item_id": key})
    assert response.status_code == 200
    row = json.loads(path.read_text())
    assert row["item_id"] == key
    assert row["result"] is False
    assert row["endpoint"] == "/simple_predict"
