from dataclasses import dataclass, asdict

SCENARIOS = ('A', 'B', 'C', 'D')

SCENARIO_DESCRIPTIONS = {
    'A': 'basin: pixels in the same HydroBASINS polygon belong to the same event',
    'B': f'distance: pixels closer than separation_deg (single linkage) belong to the same event',
    'C': 'basin then distance: same basin AND closer than separation_deg',
    'D': 'rain (phase 2): same contiguous rain cell, or closer than separation_deg',
}


@dataclass
class EventDefinitionConfig:
    # spatial grouping scenario (A, B, C or D)
    scenario: str = 'C'
    # max distance (degrees) between two flooded pixels of the same event (scenarios B, C, D)
    separation_deg: float = 0.25
    # HydroBASINS level used for scenarios A and C (1..12); event names use MAIN_BAS
    hybas_level: int = 6
    # temporal continuity: an event survives up to `max_gap_days` days without any flooded pixel
    max_gap_days: int = 1
    # a pixel is "flooded" if its JBA depth band >= trigger_band (1 = any non-null pixel)
    trigger_band: int = 1
    # working grid (degrees) on which 30 m JBA pixels are aggregated ("any flooded" in the cell)
    work_res_deg: float = 0.01
    # tropical cyclones
    tc_enabled: bool = True
    tc_distance_deg: float = 0.25      # track must pass within this distance of flooded pixels
    tc_lookback_days: int = 3          # ... during the last n days
    tc_fallback_radius_km: float = 150.0  # swath radius when R34 is missing in IBTrACS
    # rain connectivity (scenario D, phase 2)
    rain_threshold_mm: float = 20.0
    rain_window_days: int = 2
    # clusters with fewer working-grid cells are ignored (0 = keep everything)
    min_event_cells: int = 0

    def __post_init__(self):
        if self.scenario not in SCENARIOS:
            raise ValueError(f'Unknown scenario {self.scenario!r}, expected one of {SCENARIOS}')
        if self.max_gap_days < 0:
            raise ValueError('max_gap_days must be >= 0')

    @property
    def uses_basins(self) -> bool:
        return self.scenario in ('A', 'C')

    @property
    def uses_distance(self) -> bool:
        return self.scenario in ('B', 'C', 'D')

    def separation_cells(self) -> float:
        return self.separation_deg / self.work_res_deg

    def to_dict(self) -> dict:
        return asdict(self)
