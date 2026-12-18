"""controller/logic.py birim testleri (docs/contracts.md Bölüm 9).

Kafka ya da Docker gerektirmez; yalnızca Python standart kütüphanesi.
Çalıştırma (repo kökünden):  python -m unittest discover -s controller/tests -v

Ayarlar config/thresholds.yaml → control ile aynı yapıdadır; testler değerleri burada sabitler,
böylece kalibrasyonda yaml değişse de kuralların kendisi test edilmiş olur.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from logic import Controller, run_mode  # noqa: E402

CONTROL = {
    "consecutive_high_windows": 3,
    "hysteresis": {"enter_level": "high", "exit_level": "low", "consecutive_exit_windows": 2},
    "min_control_interval_s": 90,
    "direction_programs": {"main": "main-long-green", "side": "side-priority"},
}
JUNCTIONS = {
    "J1": {"fixed": "fixed", "alternatives": ["main-long-green", "side-priority"]},
    "J2": {"fixed": "fixed", "alternatives": ["main-long-green"]},
    "J3": {"fixed": "fixed", "alternatives": ["main-long-green", "side-priority"]},
}
RUN = "main-surge_s11_adaptive_20261212T1200"
WIN = 30.0


def metric(level, start, run_id=RUN, jid="J1", main=10.0, side=5.0):
    return {"run_id": run_id, "junction_id": jid, "window_start": start, "window_end": start + WIN,
            "level": level, "main_occupancy_pct": main, "side_occupancy_pct": side,
            "avg_occupancy_pct": 8.0, "avg_queue_veh": 4.0, "t0_max": 1000 + int(start), "t1": 2000 + int(start)}


def feed(ctl, levels, start=0.0, **kw):
    """Ardışık pencereleri (l/m/h harfleri) sırayla verir; (pencere_sonu, komut) listesi döndürür."""
    names = {"l": "low", "m": "medium", "h": "high"}
    out = []
    for i, ch in enumerate(levels):
        s = start + i * WIN
        cmd = ctl.on_metric(metric(names[ch], s, **kw), now_ms=3000)
        if cmd:
            out.append((s + WIN, cmd))
    return out


class EnterRule(unittest.TestCase):
    def setUp(self):
        self.ctl = Controller(CONTROL, JUNCTIONS)

    def test_n_ardisik_high_sonra_yogun_plana_gecer(self):
        cmds = feed(self.ctl, "hhh")
        self.assertEqual(len(cmds), 1)
        end, cmd = cmds[0]
        self.assertEqual(end, 90)
        self.assertEqual((cmd["reason"], cmd["old_program_id"], cmd["new_program_id"]),
                         ("enter_high", "fixed", "main-long-green"))
        self.assertEqual(cmd["trigger"]["consecutive_windows"], 3)

    def test_n_den_az_high_karar_uretmez(self):
        self.assertEqual(feed(self.ctl, "hh"), [])

    def test_araya_giren_medium_sayaci_sifirlar(self):
        self.assertEqual(feed(self.ctl, "hhmhhmhh"), [])

    def test_atlanan_pencere_sayaci_sifirlar(self):
        feed(self.ctl, "hh")                                  # 0-30, 30-60
        self.assertEqual(feed(self.ctl, "h", start=90.0), [])  # 60-90 eksik → ardışıklık bozuldu
        self.assertEqual(len(feed(self.ctl, "hh", start=120.0)), 1)  # 90,120,150 → yeniden 3 ardışık


class PlanChoice(unittest.TestCase):
    def setUp(self):
        self.ctl = Controller(CONTROL, JUNCTIONS)

    def test_yan_yol_daha_doluysa_side_priority(self):
        (_, cmd), = feed(self.ctl, "hhh", main=10.0, side=40.0)
        self.assertEqual(cmd["new_program_id"], "side-priority")

    def test_ana_aks_daha_doluysa_main_long_green(self):
        (_, cmd), = feed(self.ctl, "hhh", main=40.0, side=10.0)
        self.assertEqual(cmd["new_program_id"], "main-long-green")

    def test_yan_dedektor_yoksa_ana_aks_plani(self):
        (_, cmd), = feed(self.ctl, "hhh", jid="J3", main=10.0, side=None)
        self.assertEqual(cmd["new_program_id"], "main-long-green")

    def test_j2de_yan_yol_plani_yok_ana_aksa_duser(self):
        (_, cmd), = feed(self.ctl, "hhh", jid="J2", main=10.0, side=40.0)
        self.assertEqual(cmd["new_program_id"], "main-long-green")


class Hysteresis(unittest.TestCase):
    def setUp(self):
        self.ctl = Controller(CONTROL, JUNCTIONS)
        feed(self.ctl, "hhh")                                 # 90'da yoğun plana geçildi

    def test_medium_duzeyinde_plan_degismez(self):
        self.assertEqual(feed(self.ctl, "mmmmmmmm", start=90.0), [])

    def test_high_ile_medium_arasinda_titresim_olmaz(self):
        self.assertEqual(feed(self.ctl, "mhmhmhmh", start=90.0), [])

    def test_m_ardisik_low_sonra_sabit_plana_doner(self):
        cmds = feed(self.ctl, "mmllll", start=90.0)           # m: 90-150, l: 150-270
        self.assertEqual(len(cmds), 1)
        end, cmd = cmds[0]
        self.assertEqual(end, 210)                            # 2. ardışık low penceresinin (180-210) sonu
        self.assertEqual((cmd["reason"], cmd["old_program_id"], cmd["new_program_id"]),
                         ("exit_high", "main-long-green", "fixed"))

    def test_tek_low_yetmez(self):
        self.assertEqual(feed(self.ctl, "mmlmlm", start=90.0), [])


class MinInterval(unittest.TestCase):
    def setUp(self):
        self.ctl = Controller(CONTROL, JUNCTIONS)

    def test_min_aralik_dolmadan_donus_yapilmaz(self):
        feed(self.ctl, "hhh")                                 # karar: 90
        cmds = feed(self.ctl, "lll", start=90.0)              # 120 ve 150 erken, 180 = 90 + 90
        self.assertEqual([end for end, _ in cmds], [180])

    def test_min_aralik_dolmadan_yeniden_giris_yapilmaz(self):
        ctl = Controller({**CONTROL, "min_control_interval_s": 150}, JUNCTIONS)
        feed(ctl, "hhh")                                      # giriş: 90
        exit_cmds = feed(ctl, "llllll", start=90.0)           # çıkış ancak 240'ta (90 + 150)
        self.assertEqual([end for end, _ in exit_cmds], [240])
        reenter = feed(ctl, "hhhhhh", start=270.0)            # 360'ta 3 ardışık ama 240 + 150 = 390
        self.assertEqual([end for end, _ in reenter], [390])


class Isolation(unittest.TestCase):
    def setUp(self):
        self.ctl = Controller(CONTROL, JUNCTIONS)

    def test_fixed_kosulara_komut_uretilmez(self):
        self.assertEqual(feed(self.ctl, "hhhhhh", run_id="main-surge_s11_fixed_20261212T1200"), [])

    def test_bicimi_bozuk_run_id_yok_sayilir(self):
        self.assertEqual(feed(self.ctl, "hhh", run_id="deneme"), [])

    def test_bilinmeyen_kavsak_yok_sayilir(self):
        self.assertEqual(feed(self.ctl, "hhh", jid="J9"), [])

    def test_kosular_ve_kavsaklar_birbirinden_bagimsiz(self):
        other = "main-surge_s22_adaptive_20261212T1300"
        for i, (a, b) in enumerate(zip("hhh", "hhl")):
            s = i * WIN
            self.ctl.on_metric(metric({"h": "high", "l": "low"}[a], s, run_id=RUN, jid="J1"))
            self.ctl.on_metric(metric({"h": "high", "l": "low"}[b], s, run_id=other, jid="J1"))
        self.assertEqual(self.ctl.states[(RUN, "J1")].program, "main-long-green")
        self.assertEqual(self.ctl.states[(other, "J1")].program, "fixed")
        self.assertNotIn((RUN, "J3"), self.ctl.states)


class CommandMessage(unittest.TestCase):
    def test_komut_sozlesmedeki_alanlari_tasir(self):
        ctl = Controller(CONTROL, JUNCTIONS)
        (_, cmd), = feed(ctl, "hhh")
        for field in ("run_id", "command_id", "junction_id", "old_program_id", "new_program_id",
                      "reason", "trigger", "window_end", "t0", "t1", "t2"):
            self.assertIn(field, cmd)
        self.assertEqual((cmd["t0"], cmd["t1"], cmd["t2"]), (1060, 2060, 3000))  # son pencereden + now_ms
        self.assertEqual(cmd["window_end"], 90)

    def test_her_komutun_kimligi_farkli(self):
        ctl = Controller({**CONTROL, "min_control_interval_s": 0}, JUNCTIONS)
        cmds = feed(ctl, "hhhll")
        self.assertEqual(len(cmds), 2)
        self.assertNotEqual(cmds[0][1]["command_id"], cmds[1][1]["command_id"])


class Config(unittest.TestCase):
    def test_cikis_duzeyi_giristen_dusuk_olmali(self):
        bad = {**CONTROL, "hysteresis": {**CONTROL["hysteresis"], "exit_level": "high"}}
        with self.assertRaises(ValueError):
            Controller(bad, JUNCTIONS)

    def test_run_mode_run_id_den_okunur(self):
        self.assertEqual(run_mode("side-inflow_s33_adaptive_20261212T1200"), "adaptive")
        self.assertEqual(run_mode("normal_s11_fixed_20261212T1200"), "fixed")
        self.assertIsNone(run_mode(""))


if __name__ == "__main__":
    unittest.main()
