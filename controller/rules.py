"""Eşik tabanlı karar kuralları. Kafka'dan ve SUMO'dan bağımsızdır, tek başına test edilebilir.

Her kavşak için Spark'ın pencere özetine bakılır:
  - yoğunluk seviyesi: düşük / orta / yüksek
  - yüksek seviye art arda HIGH_WINDOWS pencere sürerse ana yola öncelik veren plana geçilir
  - düşük seviye art arda LOW_WINDOWS pencere sürerse sabit plana dönülür
  - her plan değişiminden sonra en az MIN_HOLD_WINDOWS pencere yeni karar verilmez
Geçiş eşiği ile dönüş eşiğinin farklı olması (hysteresis) ve bekleme süresi,
ışığın sürekli plan değiştirip durmasını önler.
"""

from dataclasses import dataclass, field

LOW, MEDIUM, HIGH = "dusuk", "orta", "yuksek"


@dataclass
class Thresholds:
    high_queue: float = 8       # en uzun şerit kuyruğu (araç) bu değer ve üstündeyse yüksek
    high_wait: float = 40       # şerit başına ortalama bekleme (sn) bu değer ve üstündeyse yüksek
    low_queue: float = 5        # kuyruk bu değer ve altında...
    low_wait: float = 20        # ...ve bekleme bu değer ve altındaysa düşük
    high_windows: int = 2       # kaç ardışık yüksek pencereden sonra ana_yol planına geçilir
    low_windows: int = 10       # kaç ardışık düşük pencereden sonra sabit plana dönülür
    min_hold_windows: int = 6   # plan değiştikten sonra en az kaç pencere beklenir
    fixed_program: str = "sabit"
    priority_program: str = "ana_yol"


def classify(max_queue: float, avg_wait: float, t: Thresholds) -> str:
    if max_queue >= t.high_queue or avg_wait >= t.high_wait:
        return HIGH
    if max_queue <= t.low_queue and avg_wait <= t.low_wait:
        return LOW
    return MEDIUM


@dataclass
class IntersectionState:
    program: str = "sabit"
    high_streak: int = 0
    low_streak: int = 0
    windows_since_change: int = 10**6


@dataclass
class Decision:
    level: str
    from_program: str
    to_program: str
    reason: str


@dataclass
class Controller:
    t: Thresholds = field(default_factory=Thresholds)
    states: dict = field(default_factory=dict)

    def on_window(self, key, max_queue: float, avg_wait: float):
        """Bir pencere özeti geldiğinde çağrılır. Plan değişecekse Decision, yoksa None döner.

        key: kavşağı (ve koşuyu) ayırt eden anahtar, örn. (run_id, "K2")
        """
        s = self.states.setdefault(key, IntersectionState(program=self.t.fixed_program))
        level = classify(max_queue, avg_wait, self.t)
        s.high_streak = s.high_streak + 1 if level == HIGH else 0
        s.low_streak = s.low_streak + 1 if level == LOW else 0
        s.windows_since_change += 1

        if s.windows_since_change < self.t.min_hold_windows:
            return None

        target = None
        if s.program != self.t.priority_program and s.high_streak >= self.t.high_windows:
            target = self.t.priority_program
            reason = f"{s.high_streak} pencere yuksek (kuyruk={max_queue:.0f}, bekleme={avg_wait:.1f} sn)"
        elif s.program != self.t.fixed_program and s.low_streak >= self.t.low_windows:
            target = self.t.fixed_program
            reason = f"{s.low_streak} pencere dusuk (kuyruk={max_queue:.0f}, bekleme={avg_wait:.1f} sn)"
        if target is None:
            return None

        decision = Decision(level=level, from_program=s.program, to_program=target, reason=reason)
        s.program = target
        s.windows_since_change = 0
        s.high_streak = s.low_streak = 0
        return decision
