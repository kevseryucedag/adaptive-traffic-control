"""
Eşik tabanlı karar mantığı (docs/contracts.md Bölüm 9).

Kafka'dan bağımsızdır: bir traffic.metrics kaydı alır, gerekiyorsa signal.commands kaydı döndürür.
Birim testleri bu modüle yazılır (controller/tests/).

Kurallar (değerler config/thresholds.yaml → control):
  - Kavşak sabit plandayken düzey N ardışık pencere boyunca enter_level (ör. high) ise → yoğun plana geç (enter_high).
    Plan, yoğun yöne göre seçilir: side_occupancy_pct > main_occupancy_pct ise yan yol planı, değilse ana aks planı.
  - Kavşak yoğun plandayken düzey M ardışık pencere boyunca exit_level (ör. low) veya altındaysa → sabit plana dön (exit_high).
    Giriş ve çıkış düzeyleri farklı olduğu için arada kalan düzeyde (ör. medium) plan değişmez: titreşim önlenir (hysteresis).
  - Aynı kavşakta iki plan değişikliği arasında en az min_control_interval_s simülasyon saniyesi olmalı.
  - Ardışıklık pencerelerin art arda gelmesiyle sayılır; araya boşluk girerse sayaçlar sıfırlanır.
  - Yalnızca adaptive koşularda komut üretilir (Bölüm 3). Kontrol türü run_id'deki <kontrol> kısmından okunur (Bölüm 1).
"""
import re
import time
import uuid

LEVEL_RANK = {"low": 0, "medium": 1, "high": 2}
RUN_ID_RE = re.compile(r"^.+_s\d+_(fixed|adaptive)_[^_]+$")   # <senaryo>_s<seed>_<kontrol>_<başlangıç>


def run_mode(run_id):
    m = RUN_ID_RE.match(run_id or "")
    return m.group(1) if m else None


class JunctionState:
    def __init__(self, fixed_program):
        self.program = fixed_program     # karar servisinin bildiği güncel plan
        self.enter_streak = 0
        self.exit_streak = 0
        self.last_window_end = None
        self.last_change_s = None        # son kararın pencere bitişi (sim s)


class Controller:
    def __init__(self, control_cfg, junctions):
        """
        control_cfg: thresholds.yaml → control
        junctions:   {junction_id: {"fixed": "fixed", "alternatives": [...]}}  (network.yaml → programs)
        """
        h = control_cfg["hysteresis"]
        self.n_enter = int(control_cfg["consecutive_high_windows"])
        self.n_exit = int(h["consecutive_exit_windows"])
        self.enter_rank = LEVEL_RANK[h["enter_level"]]
        self.exit_rank = LEVEL_RANK[h["exit_level"]]
        if self.exit_rank >= self.enter_rank:
            raise ValueError("thresholds.yaml: hysteresis.exit_level, enter_level'dan düşük olmalı")
        self.min_interval_s = float(control_cfg["min_control_interval_s"])
        self.direction_programs = control_cfg["direction_programs"]
        self.junctions = junctions
        self.states = {}                 # (run_id, junction_id) -> JunctionState

    def _choose(self, junction_id, m):
        side, main = m.get("side_occupancy_pct"), m.get("main_occupancy_pct")
        direction = "side" if side is not None and main is not None and side > main else "main"
        program = self.direction_programs[direction]
        alternatives = self.junctions[junction_id]["alternatives"]
        if program not in alternatives:   # ör. J2'de yan yol planı yok
            program = self.direction_programs["main"]
        return program if program in alternatives else alternatives[0]

    def on_metric(self, m, now_ms=None):
        """Bir traffic.metrics kaydını işler; komut gerekiyorsa signal.commands kaydını (dict) döndürür."""
        run_id, jid = m.get("run_id"), m.get("junction_id")
        if run_mode(run_id) != "adaptive" or jid not in self.junctions:
            return None
        fixed = self.junctions[jid]["fixed"]
        st = self.states.setdefault((run_id, jid), JunctionState(fixed))

        if st.last_window_end is not None and abs(float(m["window_start"]) - st.last_window_end) > 1e-6:
            st.enter_streak = st.exit_streak = 0      # pencere atlandı → ardışıklık bozuldu
        st.last_window_end = float(m["window_end"])

        rank = LEVEL_RANK.get(m.get("level"), 0)
        st.enter_streak = st.enter_streak + 1 if rank >= self.enter_rank else 0
        st.exit_streak = st.exit_streak + 1 if rank <= self.exit_rank else 0

        if st.last_change_s is not None and st.last_window_end - st.last_change_s < self.min_interval_s:
            return None

        if st.program == fixed and st.enter_streak >= self.n_enter:
            new, reason, streak = self._choose(jid, m), "enter_high", st.enter_streak
        elif st.program != fixed and st.exit_streak >= self.n_exit:
            new, reason, streak = fixed, "exit_high", st.exit_streak
        else:
            return None

        cmd = {
            "run_id": run_id,
            "command_id": str(uuid.uuid4()),
            "junction_id": jid,
            "old_program_id": st.program,
            "new_program_id": new,
            "reason": reason,
            "trigger": {
                "level": m.get("level"),
                "avg_occupancy_pct": m.get("avg_occupancy_pct"),
                "main_occupancy_pct": m.get("main_occupancy_pct"),
                "side_occupancy_pct": m.get("side_occupancy_pct"),
                "avg_queue_veh": m.get("avg_queue_veh"),
                "consecutive_windows": streak,
            },
            "window_end": st.last_window_end,
            "t0": m.get("t0_max"),
            "t1": m.get("t1"),
            "t2": now_ms if now_ms is not None else int(time.time() * 1000),
        }
        st.program = new
        st.last_change_s = st.last_window_end
        st.enter_streak = st.exit_streak = 0
        return cmd