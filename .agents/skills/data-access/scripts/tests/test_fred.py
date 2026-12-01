"""FRED 取数离线测试：途中的单系列失败不得吞掉其他原始数据。"""
import os
import sys
from threading import Barrier, Lock

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from sources import _http, macro_us, mappers_global


def test_fred_isolates_timed_out_series_and_preserves_raw(monkeypatch, tmp_path):
    barrier, lock = Barrier(2), Lock()
    calls = []

    def get(url, *, params, headers, ext, timeout, session):
        assert headers["User-Agent"] == session.headers["User-Agent"]
        sid = params["id"]
        assert params["cosd"] == "2026-01-01" and timeout <= 8 and ext == "csv"
        with lock:
            calls.append(sid)
        if sid in ("UNRATE", "CPIAUCSL"):
            barrier.wait(timeout=3)  # 顺序取数会卡在这里,且会让本测试失败
        if sid == "UNRATE":
            raise TimeoutError("源响应超时")
        text = f"observation_date,{sid}\n2026-01-01,123.4\n2026-02-01,.\n"
        _http.record_raw(text.encode(), ext, url + "?id=" + sid)
        return text

    monkeypatch.setattr(macro_us, "official_get", get)
    ctx = {"script": "fred_us_macro", "source": "fred", "endpoint": "fredgraph.csv", "out_dir": str(tmp_path)}
    with _http.capture(str(tmp_path), "fred", "fredgraph.csv") as cap:
        r = macro_us.fred_series("UNRATE,CPIAUCSL,cpiAUCSL,PAYEMS", start="2026-01-01")
        mapped = mappers_global.fred_map(r, ctx)
    assert sorted(calls) == ["CPIAUCSL", "PAYEMS", "UNRATE"]
    assert list(r["series"]) == ["CPIAUCSL", "PAYEMS"]
    assert r["series"]["CPIAUCSL"] == {"rows": [["2026-01-01", "123.4"]], "blank": 1}
    assert r["errors"] == {"UNRATE": "源响应超时"}
    assert len(mapped["evidence"]) == 4 and mapped["missing"][0]["field"] == "us_unemployment_rate_latest"
    assert {x["url"].split("=")[-1] for x in cap.raws if x["kind"] == "raw"} == {"CPIAUCSL", "PAYEMS"}
    assert all((tmp_path / e["raw_ref"]).is_file() for e in mapped["evidence"])


def test_fred_does_not_accept_a_wrong_series_or_error_page(monkeypatch):
    monkeypatch.setattr(macro_us, "official_get", lambda *a, **kw: "observation_date,UNRATE\n2026-01-01,4.3\n")
    with pytest.raises(RuntimeError, match="全部没取到:CPIAUCSL:.*不是这个系列"):
        macro_us.fred_series("CPIAUCSL", start="2026-01-01")
