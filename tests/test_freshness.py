"""Tests de la logique de fraîcheur (sans Cassandra)."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
import freshness as f  # noqa: E402

NOW = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)


def row(minutes_ago, naive=True):
    ts = NOW - timedelta(minutes=minutes_ago)
    return {"written_at": ts.replace(tzinfo=None) if naive else ts}


def test_job_frais():
    r = f.evaluate("streaming_indicators", row(1), 5, NOW)
    assert round(r.age_minutes, 1) == 1.0 and "il y a 1.0 min" in r.message


def test_horodatage_naif_cassandra_traite_comme_utc():
    assert f.evaluate("j", row(2, naive=True), 5, NOW).age_minutes == pytest.approx(2.0)
    assert f.evaluate("j", row(2, naive=False), 5, NOW).age_minutes == pytest.approx(2.0)


def test_job_perime_leve_une_erreur_avec_l_age():
    with pytest.raises(f.StaleHeartbeat, match=r"il y a 12\.0 min"):
        f.evaluate("j", row(12), 5, NOW)


def test_seuil_exact_accepte():
    assert f.evaluate("j", row(5), 5, NOW).age_minutes == pytest.approx(5.0)


def test_aucune_ligne_ou_written_at_vide():
    with pytest.raises(f.StaleHeartbeat, match="jamais écrit"):
        f.evaluate("j", None, 5, NOW)
    with pytest.raises(f.StaleHeartbeat):
        f.evaluate("j", {"written_at": None}, 5, NOW)


def test_horodatage_dans_le_futur_signale_un_probleme_de_fuseau():
    with pytest.raises(f.StaleHeartbeat, match="fuseau"):
        f.evaluate("j", row(-90), 5, NOW)        # 90 min dans le futur (UTC+1 oublié, par exemple)
    assert f.evaluate("j", row(-1), 5, NOW)      # petit décalage d'horloge toléré


def test_check_utilise_le_lecteur_injecte():
    r = f.check("streaming_indicators", 5, fetch=lambda job: row(1), now=NOW)
    assert r.job_name == "streaming_indicators"


def test_cli_codes_de_sortie(monkeypatch, capsys):
    monkeypatch.setattr(f, "fetch_heartbeat", lambda job: {"written_at": datetime.now(timezone.utc)})
    assert f.main(["--job", "x"]) == 0
    monkeypatch.setattr(f, "fetch_heartbeat", lambda job: None)
    assert f.main(["--job", "x"]) == 1
    assert "ÉCHEC" in capsys.readouterr().err


def test_cassandra_illisible_donne_un_message_clair_et_le_code_2(monkeypatch, capsys):
    def boom(job):
        raise f.CassandraUnavailable("impossible de lire Cassandra (cassandra:9042, keyspace datapulse)")

    monkeypatch.setattr(f, "fetch_heartbeat", boom)
    assert f.main(["--job", "x"]) == 2
    err = capsys.readouterr().err
    assert "ERREUR" in err and "cassandra:9042" in err
