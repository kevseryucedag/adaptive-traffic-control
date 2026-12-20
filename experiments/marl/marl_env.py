"""sumo-rl (PettingZoo) ortamını EPyMARL'ın gymma arayüzüne bağlar.

Her trafik ışığı bir ajandır. Gözlem, aksiyon ve ödül sumo-rl varsayılanlarıdır:
gözlem = faz + şerit yoğunluğu + şerit kuyruğu, aksiyon = sonraki yeşil faz, ödül = bekleme süresindeki azalma.
Kullanım (EPyMARL): --env-config=gymma with env_args.key="marl_env:SumoMA-v0"
"""
import os

import gymnasium as gym
import sumo_rl
from gymnasium.spaces import Tuple

_NETS = os.path.join(os.path.dirname(sumo_rl.__file__), "nets")


class SumoMA(gym.Env):
    metadata = {"render_modes": []}

    def __init__(self, net_file=None, route_file=None, num_seconds=3600, delta_time=5, sumo_seed=11,
                 additional_sumo_cmd=None, **kwargs):
        net_file = net_file or os.path.join(_NETS, "2x2grid", "2x2.net.xml")
        route_file = route_file or os.path.join(_NETS, "2x2grid", "2x2.rou.xml")
        self.pz = sumo_rl.parallel_env(net_file=net_file, route_file=route_file, num_seconds=num_seconds,
                                       delta_time=delta_time, use_gui=False, sumo_seed=sumo_seed,
                                       sumo_warnings=False, additional_sumo_cmd=additional_sumo_cmd, **kwargs)
        self.agents = list(self.pz.possible_agents)
        self.n_agents = len(self.agents)
        self.observation_space = Tuple([self.pz.observation_space(a) for a in self.agents])
        self.action_space = Tuple([self.pz.action_space(a) for a in self.agents])
        self._last_obs = None

    def reset(self, seed=None, options=None):
        obs, _ = self.pz.reset()
        self._last_obs = {a: obs[a] for a in self.agents}
        return tuple(self._last_obs[a] for a in self.agents), {}

    def step(self, actions):
        act = {a: int(x) for a, x in zip(self.agents, actions)}
        obs, rew, term, trunc, _ = self.pz.step(act)
        self._last_obs.update({a: o for a, o in obs.items() if a in self._last_obs})
        done = (not self.pz.agents) or all(term.values()) or all(trunc.values())
        rewards = [float(rew.get(a, 0.0)) for a in self.agents]
        return tuple(self._last_obs[a] for a in self.agents), rewards, done, False, {}

    def close(self):
        self.pz.close()


gym.register(id="SumoMA-v0", entry_point="marl_env:SumoMA")
