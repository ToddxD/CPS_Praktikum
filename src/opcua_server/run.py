import asyncio
import collections
import datetime as dt
import heapq
import itertools
import json
import os
import random
from datetime import datetime, timezone

from asyncua import Server, ua
from mqtt.mqtt_wrapper import MQTTWrapper


DEFAULT_NS_URI = "http://haw-hamburg.de/cps"
DEFAULT_MQTT_HOST = "mqttbroker"
DEFAULT_MQTT_PORT = 1883
DEFAULT_MQTT_TOPIC = "generator/jobs"
DEFAULT_POWER_LIMIT_W = 2000.0  # feste Anschlussleistung des Produktionssystems
# Instanzname:Maschinentyp -- je Typ 3 Instanzen (Name: FDM_<Typ>_<Nr>)
DEFAULT_MACHINES = ",".join(f"FDM_{t}_{i}:{t}" for t in (1, 2, 3) for i in (1, 2, 3))
TICK_TOPIC = "tickgen/tick"
# Zuweisungsmodus, umschaltbar per MQTT (FUXA): "zufall" = Aufgabe 2 (keine Koordination),
# "zentral" = Aufgabe 3 (zentrale Queue, Auswahl nach zuweisung_ablauf.drawio)
MODE_TOPIC = os.getenv("MODE_TOPIC", "fuxa/zuweisung/modus")
MODES = ("zufall", "zentral")
# Vergleich der Modi: Ergebnisse je Job (von den FDM-Workern) und Reset aus FUXA
RESULT_TOPIC = os.getenv("RESULT_TOPIC", "fdm/ergebnis")  # je Instanz eigenes Topic
RESET_TOPIC = "fuxa/vergleich/reset"
# Kennzahl -> OPC-UA-Datentyp (Knoten Vergleich.<modus>.<kennzahl>)
VERGLEICH_KENNZAHLEN = {
    "Jobs": ua.VariantType.Int32,               # fertige Jobs
    "DeadlinesErfuellt": ua.VariantType.Int32,
    "DeadlinesVerletzt": ua.VariantType.Int32,
    "Abgebrochen": ua.VariantType.Int32,        # z. B. durch Maschinenfehler
    "TermintreueProzent": ua.VariantType.Double,
    "DurchlaufzeitMittel": ua.VariantType.Double,  # Sim-Minuten, Freigabe bis Ende
    "WartezeitMittel": ua.VariantType.Double,      # Sim-Minuten, Freigabe bis Start
    "EnergieProJob": ua.VariantType.Double,        # Wh
    "VerpasstLetzte100": ua.VariantType.Double,    # % verpasste Deadlines der letzten 100 Jobs
    "EnergieWartenLetzte100": ua.VariantType.Double,     # % der letzten 100 Jobs mit Wartezeit auf Energie
    "EnergieWartezeitLetzte100": ua.VariantType.Double,  # Ø Sim-Minuten Wartezeit (nur Jobs, die gewartet haben)
}
TYPEN = (1, 2, 3)
for _t in TYPEN:  # je Maschinentyp: fertige Jobs und mittlere Durchlaufzeit
    VERGLEICH_KENNZAHLEN[f"Typ{_t}Jobs"] = ua.VariantType.Int32
    VERGLEICH_KENNZAHLEN[f"Typ{_t}DurchlaufzeitMittel"] = ua.VariantType.Double

# Stufenprofile [(Power W, Dauer min), ...] je Maschinentyp und Jobtyp (Aufgabenblatt 2.1.2).
# Kopie der Tabelle aus src/fdm/run.py -- bei Aenderungen beide Stellen anpassen.
PROFILES: dict[int, dict[int, list[tuple[float, float]]]] = {
    1: {
        1: [(364, 2), (196, 50), (42, 6)],
        2: [(357, 2), (203, 62), (43, 6)],
        3: [(370, 6), (242, 50), (42, 10)],
        4: [(354, 2), (201, 28), (48, 6)],
    },
    2: {
        1: [(352, 12), (300, 24), (43, 12)],
        2: [(373, 10), (320, 26), (48, 14)],
        3: [(371, 14), (338, 22), (43, 14)],
        4: [(371, 10), (334, 12), (45, 12)],
    },
    3: {
        1: [(371, 8), (302, 34), (43, 12)],
        2: [(372, 8), (379, 38), (44, 12)],
        3: [(372, 8), (290, 32), (43, 12)],
        4: [(372, 8), (303, 30), (46, 12)],
    },
}


def _parse_dt(value) -> datetime:
    if isinstance(value, datetime):
        dt_val = value
    elif isinstance(value, (int, float)):
        dt_val = datetime.fromtimestamp(value, tz=timezone.utc)
    elif isinstance(value, str) and value:
        dt_val = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        dt_val = datetime.now(timezone.utc)
    if dt_val.tzinfo is None:
        dt_val = dt_val.replace(tzinfo=timezone.utc)
    return dt_val


class OpcUaServer:
    def __init__(self):
        self.server = Server()
        self.ns_uri = os.getenv("OPC_NS_URI", DEFAULT_NS_URI)
        self.mqtt_host = os.getenv("MQTT_HOST", DEFAULT_MQTT_HOST)
        self.mqtt_port = int(os.getenv("MQTT_PORT", str(DEFAULT_MQTT_PORT)))
        self.mqtt_topic = os.getenv("MQTT_TOPIC", DEFAULT_MQTT_TOPIC)
        self.machines_spec = os.getenv("OPC_MACHINES", DEFAULT_MACHINES)
        self.namespace = None
        self.machines: dict[str, object] = {}
        self.queues: dict[str, collections.deque] = {}
        self._last_queue_len: dict[str, int] = {}
        self.power_limit = float(os.getenv("POWER_LIMIT_W", str(DEFAULT_POWER_LIMIT_W)))
        self.mqtt_queue: asyncio.Queue = asyncio.Queue()
        self.mqtt: MQTTWrapper | None = None
        self.machine_types: dict[str, int] = {}
        self.mode = os.getenv("ZUWEISUNG", "zufall").strip().lower()
        if self.mode not in MODES:
            self.mode = "zufall"
        self.central: list = []  # Heap (deadline, laufende Nr., job) -> frueheste Deadline zuerst
        self._seq = itertools.count()
        self.sim_now: datetime | None = None
        self.job_mode: dict[str, str] = {}  # job_id -> Modus, in dem der Job gestartet wurde
        # Wartezeit auf Energie: der Server sieht, wann eine Anfrage nicht bedient werden kann
        self.machine_job: dict[str, str] = {}        # Maschine -> laufender Job
        self.energy_wait_since: dict[str, datetime] = {}  # Maschine -> wartet seit (Sim-Zeit)
        self.energy_wait_min: dict[str, float] = {}  # job_id -> Sim-Minuten auf Energie gewartet
        self.stats = {m: self._empty_stats() for m in MODES}
        self._stats_dirty = True

    async def _add_enum_property(self, parent, name, values, node_id):
        enum_node = await parent.add_object(
            ua.NodeId(node_id, self.namespace), ua.QualifiedName(name, self.namespace)
        )
        await enum_node.add_variable(
            ua.NodeId(f"{node_id}.EnumStrings", self.namespace),
            ua.QualifiedName("EnumStrings", self.namespace),
            [ua.LocalizedText(value) for value in values],
            varianttype=ua.VariantType.LocalizedText,
        )
        return enum_node

    async def _set_data_type(self, variable, data_type):
        await variable.write_attribute(
            ua.AttributeIds.DataType,
            ua.DataValue(ua.Variant(data_type, ua.VariantType.NodeId)),
        )

    async def _make_mandatory(self, node):
        await node.add_reference(
            ua.ObjectIds.ModellingRule_Mandatory,
            ua.ObjectIds.HasModellingRule,
            forward=True,
            bidirectional=False,
        )

    @staticmethod
    def _make_job(job_id, job_type, release, deadline) -> tuple:
        return (
            str(getattr(job_id, "Value", job_id)),
            int(getattr(job_type, "Value", job_type)),
            _parse_dt(getattr(release, "Value", release)),
            _parse_dt(getattr(deadline, "Value", deadline)),
        )

    def _enqueue_job(self, machine_name, job_id, job_type, release, deadline) -> bool:
        """Job in die Warteschlange der Maschine legen (Start erledigt _dispatch_loop)."""
        if machine_name not in self.queues:
            return False
        self.queues[machine_name].append(self._make_job(job_id, job_type, release, deadline))
        return True

    def _push_central(self, job: tuple) -> None:
        """add Queue: zentrale Queue, nach Deadline sortiert."""
        heapq.heappush(self.central, (job[3], next(self._seq), job))

    def _set_mode(self, raw: str) -> None:
        """Zuweisungsmodus wechseln; bereits wartende Jobs wandern in die neue Struktur."""
        mode = raw.strip().lower()
        if mode not in MODES:
            print(f"[Zuweisung] Unbekannter Modus {raw!r} (erwartet: {', '.join(MODES)})")
            self._publish_mode()  # Anzeige auf den gueltigen Modus zuruecksetzen
            return
        if mode == self.mode:
            return
        if mode == "zentral":
            for queue in self.queues.values():
                while queue:
                    self._push_central(queue.popleft())
        else:
            names = list(self.machines)
            while self.central:
                job = heapq.heappop(self.central)[2]
                self.queues[random.choice(names)].append(job)
        self.mode = mode
        print(f"[Zuweisung] Modus jetzt: {mode}")
        self._publish_mode()

    def _publish_mode(self) -> None:
        """Modus retained melden, damit die Anzeige (FUXA) auch nach einem Neuladen stimmt."""
        if self.mqtt is not None:
            self.mqtt.client.publish(MODE_TOPIC, self.mode, retain=True)

    @staticmethod
    def _empty_stats() -> dict:
        return {"jobs": 0, "met": 0, "missed": 0, "abgebrochen": 0,
                "durchlauf": 0.0, "wartezeit": 0.0, "energie": 0.0,
                "typ": {t: {"jobs": 0, "durchlauf": 0.0} for t in TYPEN},
                "letzte100": collections.deque(maxlen=100),  # True = Deadline verpasst
                "energie_warten": collections.deque(maxlen=100)}  # Sim-Minuten Wartezeit auf Energie je Job

    def _add_result(self, raw: str) -> None:
        """Ergebnis eines Jobs dem Modus zuordnen, in dem er gestartet wurde."""
        try:
            data = json.loads(raw)
            job_id = str(data.get("job_id"))
            mode = self.job_mode.pop(job_id, None)
            warte_min = self.energy_wait_min.pop(job_id, None)
            self.machine_job = {m: j for m, j in self.machine_job.items() if j != job_id}
            if mode is None:
                return  # vor einem Server-Neustart gestartet: keinem Modus zuzuordnen
            st = self.stats[mode]
            if data.get("status") == "fertig":
                st["jobs"] += 1
                st["met" if data.get("deadline_ok") else "missed"] += 1
                st["durchlauf"] += float(data.get("durchlauf_min", 0.0))
                st["wartezeit"] += float(data.get("wartezeit_min", 0.0))
                st["energie"] += float(data.get("energie_wh", 0.0))
                st["letzte100"].append(not data.get("deadline_ok"))
                # gewartet = mindestens ein Simulationstakt (30 s) auf Energie; None = nicht gewartet
                st["energie_warten"].append(warte_min if warte_min and warte_min >= 0.5 else None)
                typ = st["typ"].get(int(data.get("machine_type", 0)))
                if typ is not None:
                    typ["jobs"] += 1
                    typ["durchlauf"] += float(data.get("durchlauf_min", 0.0))
            else:
                st["abgebrochen"] += 1
            self._stats_dirty = True
        except (ValueError, TypeError, AttributeError) as exc:
            print(f"[Vergleich] Ungueltiges Ergebnis: {exc}")

    def _reset_stats(self) -> None:
        self.stats = {m: self._empty_stats() for m in MODES}
        self._stats_dirty = True
        print("[Vergleich] Kennzahlen zurueckgesetzt.")

    async def _write_stats(self) -> None:
        ns = self.namespace
        for mode, st in self.stats.items():
            n = st["jobs"]
            values = {
                "Jobs": n,
                "DeadlinesErfuellt": st["met"],
                "DeadlinesVerletzt": st["missed"],
                "Abgebrochen": st["abgebrochen"],
                "TermintreueProzent": 100.0 * st["met"] / n if n else 0.0,
                "DurchlaufzeitMittel": st["durchlauf"] / n if n else 0.0,
                "WartezeitMittel": st["wartezeit"] / n if n else 0.0,
                "EnergieProJob": st["energie"] / n if n else 0.0,
                "VerpasstLetzte100": (
                    100.0 * sum(st["letzte100"]) / len(st["letzte100"]) if st["letzte100"] else 0.0
                ),
            }
            gewartet = [m for m in st["energie_warten"] if m is not None]
            values["EnergieWartenLetzte100"] = (
                100.0 * len(gewartet) / len(st["energie_warten"]) if st["energie_warten"] else 0.0
            )
            values["EnergieWartezeitLetzte100"] = sum(gewartet) / len(gewartet) if gewartet else 0.0
            for t, typ in st["typ"].items():
                values[f"Typ{t}Jobs"] = typ["jobs"]
                values[f"Typ{t}DurchlaufzeitMittel"] = (
                    typ["durchlauf"] / typ["jobs"] if typ["jobs"] else 0.0
                )
            for key, vtype in VERGLEICH_KENNZAHLEN.items():
                val = round(values[key], 1) if vtype == ua.VariantType.Double else values[key]
                await self.server.get_node(ua.NodeId(f"Vergleich.{mode}.{key}", ns)).write_value(
                    ua.Variant(val, vtype)
                )

    def _job_profile(self, machine_name: str, job_type: int):
        return PROFILES.get(self.machine_types.get(machine_name, 1), {}).get(job_type)

    def _start_power(self, machine_name: str, job_type: int) -> float:
        """Leistung der ersten Stufe (Vorheizen) - die braucht die Maschine sofort beim Start."""
        prof = self._job_profile(machine_name, job_type)
        return prof[0][0] if prof else float("inf")

    def _choose_machine(self, job: tuple, idle: list[str], free_w: float) -> str | None:
        """Auswahl nach dem Ablaufdiagramm. idle = verfuegbare Maschinen (Zustand 0),
        free_w = Leistung, die gerade noch frei ist.

        Energie-Einhaltung: die erste Stufe passt in die freie Leistung, die Maschine kann also
        sofort anfangen, ohne auf Energie zu warten.
        1. M = Maschinen mit Deadline- UND Energie-Einhaltung
             |M| > 1 -> energieeffizienteste,  |M| = 1 -> diese
        2. sonst M = Maschinen mit Energie-Einhaltung
             |M| > 1 -> schnellste,  |M| = 1 -> diese
             |M| = 0 -> None: Job geht zurueck in die Queue (das erledigt der Aufrufer)
        Gleichstand: Reihenfolge der Maschinennamen, damit die Regel deterministisch ist."""
        job_type, deadline = job[1], job[3]

        def dauer(m: str) -> float:  # Minuten Sim-Zeit
            prof = self._job_profile(m, job_type)
            return sum(d for _, d in prof) if prof else float("inf")

        def energie(m: str) -> float:  # Wh
            prof = self._job_profile(m, job_type)
            return sum(p * d / 60.0 for p, d in prof) if prof else float("inf")

        now = self.sim_now
        mit_energie = [m for m in idle if self._start_power(m, job_type) <= free_w]
        mit_dl_und_energie = [
            m for m in mit_energie
            if now is not None and now + dt.timedelta(minutes=dauer(m)) <= deadline
        ]
        if len(mit_dl_und_energie) > 1:
            return min(mit_dl_und_energie, key=energie)
        if len(mit_dl_und_energie) == 1:
            return mit_dl_und_energie[0]
        if len(mit_energie) > 1:
            return min(mit_energie, key=dauer)
        if len(mit_energie) == 1:
            return mit_energie[0]
        return None

    async def _start_job_on_machine(self, machine_node, job) -> None:
        ns = self.namespace
        job_id_str, job_type_int, release_dt, deadline_dt = job
        self.job_mode[job_id_str] = self.mode  # fuer den Vergleich der Modi
        self.machine_job[str(machine_node.nodeid.Identifier)] = job_id_str
        instance_job = await machine_node.get_child([f"{ns}:aktuellerJob"])

        await (await instance_job.get_child([f"{ns}:jobId"])).write_value(
            job_id_str
        )
        await (await instance_job.get_child([f"{ns}:JobTyp"])).write_attribute(
            ua.AttributeIds.Value,
            ua.DataValue(ua.Variant(job_type_int, ua.VariantType.Int32)),
        )
        await (
            await instance_job.get_child([f"{ns}:releaseTime"])
        ).write_value(release_dt)
        await (await instance_job.get_child([f"{ns}:deadline"])).write_value(
            deadline_dt
        )

        # Zustand = 1 signalisiert dem FDM-Worker, dass ein neuer Job anliegt
        zustand_node = await machine_node.get_child([f"{ns}:Zustand"])
        await zustand_node.write_attribute(
            ua.AttributeIds.Value,
            ua.DataValue(ua.Variant(1, ua.VariantType.Int32)),
        )

    async def _write_int(self, machine_node, name, value) -> None:
        node = await machine_node.get_child([f"{self.namespace}:{name}"])
        await node.write_value(ua.Variant(value, ua.VariantType.Int32))

    async def _dispatch_loop(self):
        """Gibt freien Maschinen (Zustand 0) den naechsten Job aus ihrer Warteschlange und
        erteilt die Leistung:

        Ein Worker schreibt seinen Bedarf nur in LeistungAngefordert. Allein dieser Server
        erhoeht aktuelleStufe.Power (Freigabe) -- und das nur, wenn die Summe aller Power-Werte
        danach das Limit nicht ueberschreitet. Freigaben erfolgen strikt in der Reihenfolge der
        Anfragen (FIFO), so verhungern Maschinen mit hohem Bedarf nicht. Die Schleife laeuft
        sequentiell, daher kann die Summe das Limit nie ueberschreiten (der Worker senkt Power
        beim Stufenende nur auf 0)."""
        ns = self.namespace
        # Knoten einmal aufloesen (Browse-Pfade pro Zyklus waeren bei vielen Maschinen teuer)
        nodes = {}
        for name, node in self.machines.items():
            nodes[name] = {
                "power": await node.get_child([f"{ns}:aktuelleStufe", f"{ns}:Power"]),
                "req": await node.get_child([f"{ns}:LeistungAngefordert"]),
                "avail": await node.get_child([f"{ns}:VerfuegbareLeistung"]),
                "state": await node.get_child([f"{ns}:Zustand"]),
            }
        fifo: list[str] = []  # Maschinen mit offener Leistungsanfrage, aelteste zuerst
        central_node = self.server.get_node(ua.NodeId("ZentraleWarteschlange", ns))
        mode_node = self.server.get_node(ua.NodeId("Zuweisung", ns))
        self._last_central_len = -1
        self._last_factory: dict = {}
        self._last_mode = None
        while True:
            try:
                power, req = {}, {}
                for name in self.machines:
                    power[name] = float(await nodes[name]["power"].read_value() or 0.0)
                    req[name] = float(await nodes[name]["req"].read_value() or 0.0)

                # offene Anfragen = angefordert, aber noch nicht freigegeben
                fifo = [n for n in fifo if req[n] > 0 and power[n] == 0]
                for n in [n for n in self.energy_wait_since if n not in fifo]:
                    self.energy_wait_since.pop(n)  # Anfrage zurueckgenommen (z. B. Fehler)
                for name in self.machines:
                    if req[name] > 0 and power[name] == 0 and name not in fifo:
                        fifo.append(name)

                total = sum(power.values())
                while fifo:
                    name = fifo[0]
                    # Bedarf groesser als das ganze Limit: nur freigeben, wenn nichts anderes laeuft
                    fits = total + req[name] <= self.power_limit or (
                        total == 0 and req[name] > self.power_limit
                    )
                    if not fits:
                        break  # strikte Reihenfolge: nachrangige Anfragen nicht vorziehen
                    await nodes[name]["power"].write_value(
                        ua.Variant(req[name], ua.VariantType.Double)
                    )
                    total += req[name]
                    fifo.pop(0)
                    since = self.energy_wait_since.pop(name, None)
                    job_id = self.machine_job.get(name)
                    if since is not None and job_id and self.sim_now is not None:
                        self.energy_wait_min[job_id] = self.energy_wait_min.get(job_id, 0.0) + max(
                            0.0, (self.sim_now - since).total_seconds() / 60.0
                        )
                # Was jetzt noch in der Reihe steht, wartet auf Energie (Limit oder Vorrang)
                for name in fifo:
                    if name not in self.energy_wait_since and self.machine_job.get(name):
                        self.energy_wait_since[name] = self.sim_now or datetime.now(timezone.utc)
                        self.energy_wait_min.setdefault(self.machine_job[name], 0.0)

                free = max(0.0, self.power_limit - total)
                idle: list[str] = []
                for name, node in self.machines.items():
                    await nodes[name]["avail"].write_value(
                        ua.Variant(free, ua.VariantType.Double)
                    )
                    queue = self.queues[name]
                    zustand = int(await nodes[name]["state"].read_value())
                    if zustand == 0 and queue:
                        job = queue.popleft()
                        await self._start_job_on_machine(node, job)
                        print(f"[Dispatch] '{job[0]}' (Typ {job[1]}) startet auf {name}.")
                    elif zustand == 0:
                        idle.append(name)
                    if self._last_queue_len.get(name) != len(queue):
                        await self._write_int(node, "Warteschlange", len(queue))
                        self._last_queue_len[name] = len(queue)

                # Zentrale Zuweisung: solange Jobs warten und Maschinen frei sind.
                # Frei ist, was weder laufende Stufen noch offene Anfragen belegen.
                free_w = self.power_limit - total - sum(req[n] for n in fifo)
                while self.mode == "zentral" and self.central and idle:
                    entry = heapq.heappop(self.central)  # pop Queue (frueheste Deadline)
                    job = entry[2]
                    name = self._choose_machine(job, idle, free_w)
                    if name is None:
                        # keine freie Maschine bekommt gerade genug Energie: addQueue, spaeter erneut
                        heapq.heappush(self.central, entry)
                        break
                    idle.remove(name)
                    free_w -= self._start_power(name, job[1])  # fuer weitere Jobs dieser Runde
                    await self._start_job_on_machine(self.machines[name], job)
                    print(f"[Zentral] '{job[0]}' (Typ {job[1]}) -> {name}.")

                if self._last_central_len != len(self.central):
                    await central_node.write_value(
                        ua.Variant(len(self.central), ua.VariantType.Int32)
                    )
                    self._last_central_len = len(self.central)
                factory = {"GesamtLeistung": total}
                for t in TYPEN:
                    factory[f"WarteschlangeTyp{t}"] = sum(
                        len(q) for n_, q in self.queues.items() if self.machine_types.get(n_) == t
                    )
                for key, val in factory.items():
                    if self._last_factory.get(key) != val:
                        vt = ua.VariantType.Double if key == "GesamtLeistung" else ua.VariantType.Int32
                        await self.server.get_node(ua.NodeId(key, ns)).write_value(ua.Variant(val, vt))
                        self._last_factory[key] = val
                if self._stats_dirty:
                    self._stats_dirty = False
                    await self._write_stats()
                if self._last_mode != self.mode:
                    await mode_node.write_value(ua.Variant(self.mode, ua.VariantType.String))
                    self._last_mode = self.mode
            except Exception as exc:
                print(f"[Dispatch] Fehler: {exc}")
            await asyncio.sleep(0.05)

    async def _create_machine_instances(
            self, objects_node, fdm_type, job_type, stage_type
        ):

        ns = self.namespace
        now = datetime.now(timezone.utc)

        enum_node = await objects_node.get_child([f"{ns}:Enumeration"])
        stufen_enum = await enum_node.get_child([f"{ns}:Stufen"])
        job_typ_enum = await enum_node.get_child([f"{ns}:JobTyp"])

        job_type = await self.server.nodes.base_object_type.get_child([f"{ns}:JobType"])
        stage_type = await self.server.nodes.base_object_type.get_child([f"{ns}:StufeType"])
        stufen_enum = await (
            await objects_node.get_child([f"{ns}:Enumeration"])
        ).get_child([f"{ns}:Stufen"])
        job_typ_enum = await (
            await objects_node.get_child([f"{ns}:Enumeration"])
        ).get_child([f"{ns}:JobTyp"])

        for entry in self.machines_spec.split(","):
            entry = entry.strip()
            if not entry:
                continue
            name, _, mtype = entry.partition(":")
            name = name.strip()
            self.machine_types[name] = int(mtype) if mtype.strip().isdigit() else 1

            # Die Mandatory-Kinder des FDMType (Zustand, aktuellerJob, ...) legt
            # asyncua beim Instanziieren selbst an; hier nur holen und befuellen.
            machine = await objects_node.add_object(
                ua.NodeId(name, ns),
                ua.QualifiedName(name, ns),
                fdm_type.nodeid,
            )

            async def child(parent, *names):
                return await parent.get_child([f"{ns}:{n}" for n in names])

            job_obj = await child(machine, "aktuellerJob")
            stage_obj = await child(machine, "aktuelleStufe")

            initial = [
                (await child(machine, "Zustand"), 0, ua.VariantType.Int32),
                (await child(job_obj, "jobId"), "", ua.VariantType.String),
                (await child(job_obj, "JobTyp"), 1, ua.VariantType.Int32),
                (await child(job_obj, "releaseTime"), now, ua.VariantType.DateTime),
                (await child(job_obj, "deadline"), now, ua.VariantType.DateTime),
                (await child(machine, "startzeit"), now, ua.VariantType.DateTime),
                (await child(machine, "endzeit"), now, ua.VariantType.DateTime),
                (await child(stage_obj, "Art"), 0, ua.VariantType.Int32),
                (await child(stage_obj, "Power"), 0.0, ua.VariantType.Double),
                (await child(stage_obj, "Duration"), 0.0, ua.VariantType.Double),
                (await child(machine, "VerfuegbareLeistung"), self.power_limit, ua.VariantType.Double),
                (await child(machine, "Warteschlange"), 0, ua.VariantType.Int32),
                (await child(machine, "AbgeschlosseneJobs"), 0, ua.VariantType.Int32),
                (await child(machine, "DeadlinesVerletzt"), 0, ua.VariantType.Int32),
                (await child(machine, "DeadlinesErfuellt"), 0, ua.VariantType.Int32),
                (await child(machine, "DurchlaufzeitMittel"), 0.0, ua.VariantType.Double),
                (await child(machine, "Auslastung"), 0.0, ua.VariantType.Double),
                (await child(machine, "LeistungAngefordert"), 0.0, ua.VariantType.Double),
            ]
            for node, value, vtype in initial:
                await node.write_value(ua.Variant(value, vtype))
                await node.set_writable()

            self.machines[name] = machine
            self.queues[name] = collections.deque()

    async def _create_model(self):
        objects = self.server.nodes.objects
        now = datetime.now(timezone.utc)

        enumeration = await objects.add_object(
            ua.NodeId("Enumeration", self.namespace), ua.QualifiedName("Enumeration", self.namespace)
        )
        stufen = await self._add_enum_property(
            enumeration,
            "Stufen",
            ["Preheating", "Printing", "Cooling"],
            "Stufen",
        )
        job_types = await self._add_enum_property(
            enumeration, "JobTyp", ["1", "2", "3", "4"], "JobTyp"
        )

        job_type = await self.server.nodes.base_object_type.add_object_type(
            ua.NodeId("JobType", self.namespace), ua.QualifiedName("JobType", self.namespace)
        )
        job_id = await job_type.add_variable(
            ua.NodeId("JobType.jobId", self.namespace),
            ua.QualifiedName("jobId", self.namespace),
            "",
            varianttype=ua.VariantType.String,
        )
        await self._make_mandatory(job_id)
        job_typ = await job_type.add_variable(
            ua.NodeId("JobType.JobTyp", self.namespace),
            ua.QualifiedName("JobTyp", self.namespace),
            1,
            varianttype=ua.VariantType.Int32,
        )
        await self._make_mandatory(job_typ)
        await self._set_data_type(job_typ, job_types.nodeid)
        release_time = await job_type.add_variable(
            ua.NodeId("JobType.releaseTime", self.namespace),
            ua.QualifiedName("releaseTime", self.namespace),
            now,
            varianttype=ua.VariantType.DateTime,
        )
        await self._make_mandatory(release_time)
        deadline = await job_type.add_variable(
            ua.NodeId("JobType.deadline", self.namespace),
            ua.QualifiedName("deadline", self.namespace),
            now,
            varianttype=ua.VariantType.DateTime,
        )
        await self._make_mandatory(deadline)

        stage_type = await self.server.nodes.base_object_type.add_object_type(
            ua.NodeId("StufeType", self.namespace), ua.QualifiedName("StufeType", self.namespace)
        )
        stage_art = await stage_type.add_variable(
            ua.NodeId("StufeType.Art", self.namespace),
            ua.QualifiedName("Art", self.namespace),
            0,
            varianttype=ua.VariantType.Int32,
        )
        await self._make_mandatory(stage_art)
        await self._set_data_type(stage_art, stufen.nodeid)
        power = await stage_type.add_variable(
            ua.NodeId("StufeType.Power", self.namespace),
            ua.QualifiedName("Power", self.namespace),
            0.0,
            varianttype=ua.VariantType.Double,
        )
        await self._make_mandatory(power)
        duration = await stage_type.add_variable(
            ua.NodeId("StufeType.Duration", self.namespace),
            ua.QualifiedName("Duration", self.namespace),
            0.0,
            varianttype=ua.VariantType.Double,
        )
        await self._make_mandatory(duration)

        fdm_type = await self.server.nodes.base_object_type.add_object_type(
            ua.NodeId("FDMType", self.namespace), ua.QualifiedName("FDMType", self.namespace)
        )
        state = await fdm_type.add_variable(
            ua.NodeId("FDMType.Zustand", self.namespace),
            ua.QualifiedName("Zustand", self.namespace),
            0,
            varianttype=ua.VariantType.Int32,
        )
        await self._make_mandatory(state)
        current_job = await fdm_type.add_object(
            ua.NodeId("FDMType.aktuellerJob", self.namespace),
            ua.QualifiedName("aktuellerJob", self.namespace),
            job_type.nodeid,
        )
        await self._make_mandatory(current_job)
        # Kinder (aus JobType instanziiert) ebenfalls als Mandatory markieren,
        # sonst werden sie beim Instanziieren der Maschinen uebersprungen.
        for sub in await current_job.get_children():
            await self._make_mandatory(sub)
        start_time = await fdm_type.add_variable(
            ua.NodeId("FDMType.startzeit", self.namespace),
            ua.QualifiedName("startzeit", self.namespace),
            now,
            varianttype=ua.VariantType.DateTime,
        )
        await self._make_mandatory(start_time)
        end_time = await fdm_type.add_variable(
            ua.NodeId("FDMType.endzeit", self.namespace),
            ua.QualifiedName("endzeit", self.namespace),
            now,
            varianttype=ua.VariantType.DateTime,
        )
        await self._make_mandatory(end_time)
        current_stage = await fdm_type.add_object(
            ua.NodeId("FDMType.aktuelleStufe", self.namespace),
            ua.QualifiedName("aktuelleStufe", self.namespace),
            stage_type.nodeid,
        )
        await self._make_mandatory(current_stage)
        for sub in await current_stage.get_children():
            await self._make_mandatory(sub)
        available_power = await fdm_type.add_variable(
            ua.NodeId("FDMType.VerfuegbareLeistung", self.namespace),
            ua.QualifiedName("VerfuegbareLeistung", self.namespace),
            0.0,
            varianttype=ua.VariantType.Double,
        )
        await self._make_mandatory(available_power)

        # Kennzahlen je Maschine (vom FDM-Worker bzw. Dispatcher geschrieben)
        for kpi_name, kpi_val, kpi_vt in (
            ("Warteschlange", 0, ua.VariantType.Int32),
            ("AbgeschlosseneJobs", 0, ua.VariantType.Int32),
            ("DeadlinesVerletzt", 0, ua.VariantType.Int32),
            ("DeadlinesErfuellt", 0, ua.VariantType.Int32),
            ("DurchlaufzeitMittel", 0.0, ua.VariantType.Double),  # Minuten (Sim-Zeit)
            ("Auslastung", 0.0, ua.VariantType.Double),  # Prozent, gleitend
            ("LeistungAngefordert", 0.0, ua.VariantType.Double),  # W, vom Worker gesetzt
        ):
            kpi = await fdm_type.add_variable(
                ua.NodeId(f"FDMType.{kpi_name}", self.namespace),
                ua.QualifiedName(kpi_name, self.namespace),
                kpi_val,
                varianttype=kpi_vt,
            )
            await self._make_mandatory(kpi)

        nonhierarchical = self.server.get_node(
            ua.ObjectIds.NonHierarchicalReferences
        )

        async def add_job(parent, job_id_value, job_type_value, release, deadline):
            ok = self._enqueue_job(
                str(parent.Identifier), job_id_value, job_type_value, release, deadline
            )
            return [ua.Variant(ok, ua.VariantType.Boolean)]

        checks_for = await nonhierarchical.add_reference_type(
            ua.NodeId("checksFor", self.namespace),
            ua.QualifiedName("checksFor", self.namespace),
            symmetric=False,
            inversename="isCheckedBy",
        )
        method = await fdm_type.add_method(
            ua.NodeId("FDMType.JobHinzufuegen", self.namespace),
            ua.QualifiedName("JobHinzufuegen", self.namespace),
            add_job,
            [
                ua.VariantType.String,
                ua.VariantType.Int32,
                ua.VariantType.DateTime,
                ua.VariantType.DateTime,
            ],
            [ua.VariantType.Boolean],
        )
        await self._make_mandatory(method)
        await method.add_reference(
            available_power,
            checks_for.nodeid,
            forward=True,
            bidirectional=False,
        )

        for number in (1, 2, 3):
            await self.server.nodes.base_object_type.add_object_type(
                ua.NodeId(f"Machine{number}Type", self.namespace),
                f"Machine{number}Type",
            )

        await self._create_machine_instances(objects, fdm_type, job_type, stage_type)

    def _pick_random_machine(self):
        if not self.machines:
            return None, None
        machine_name = random.choice(list(self.machines.keys()))
        return self.machines[machine_name], machine_name

    def _enqueue_mqtt_payload(self, loop: asyncio.AbstractEventLoop, payload):
        if isinstance(payload, (bytes, bytearray)):
            raw = payload.decode("utf-8")
        else:
            raw = str(payload)
        data = json.loads(raw)
        loop.call_soon_threadsafe(self.mqtt_queue.put_nowait, data)

    async def _consume_mqtt_jobs(self):
        while True:
            data = await self.mqtt_queue.get()
            try:
                machine_node, machine_name = self._pick_random_machine()
                if machine_node is None:
                    print("[MQTT] Keine Maschinen-Instanzen vorhanden.")
                    continue

                job_id = data.get("job_id", "")
                try:
                    job_typ = int(data.get("job_type", 1))
                except (TypeError, ValueError):
                    print(f"[MQTT] Unbekannter Jobtyp {data.get('job_type')!r}, nehme 1.")
                    job_typ = 1
                release = data.get("release_time", datetime.now(timezone.utc))
                default_deadline = (
                    _parse_dt(release) + dt.timedelta(hours=2)
                ).isoformat()
                deadline = data.get("deadline", default_deadline)

                if self.mode == "zentral":
                    self._push_central(self._make_job(job_id, job_typ, release, deadline))
                    print(f"[MQTT] Job '{job_id}' (Typ={job_typ}) in zentrale Queue.")
                else:
                    self._enqueue_job(machine_name, job_id, job_typ, release, deadline)
                    print(
                        f"[MQTT] Job '{job_id}' (Typ={job_typ}) zufällig "
                        f"an '{machine_name}' eingereiht."
                    )
            except Exception as exc:
                print(f"[MQTT] Fehler beim Verarbeiten der Nachricht: {exc}")
            finally:
                self.mqtt_queue.task_done()

    async def _maybe_call(self, obj: object, method_name: str, *args):
        fn = getattr(obj, method_name, None)
        if callable(fn):
            res = fn(*args)
            if asyncio.iscoroutine(res):
                return await res
            return res
        return None

    async def _start_mqtt_wrapper(self, loop: asyncio.AbstractEventLoop):
        def on_message(client, userdata, msg):
            payload = getattr(msg, "payload", msg)
            try:
                self._enqueue_mqtt_payload(loop, payload)
            except Exception as exc:
                print(f"[MQTT] Ungültige Nachricht empfangen: {exc}")

        mqtt_client = MQTTWrapper(
            broker_ip=self.mqtt_host,
            broker_port=self.mqtt_port,
            # eindeutiger Client-Name, sonst wirft der Broker eine zweite Instanz raus
            name=os.getenv("MQTT_CLIENT_NAME", "opcua_server"),
        )
        self.mqtt = mqtt_client

        # Der Client hat die Wrapper-Methode on_message schon gebunden; ein Austausch
        # des Attributs wirkt daher nicht. Callback pro Topic registrieren.
        def on_tick(client, userdata, msg):
            try:
                self.sim_now = _parse_dt(msg.payload.decode("utf-8").strip())
            except ValueError as exc:
                print(f"[MQTT] Ungültiger Tick: {exc}")

        def on_mode(client, userdata, msg):
            loop.call_soon_threadsafe(self._set_mode, msg.payload.decode("utf-8"))

        mqtt_client.subscribe(self.mqtt_topic)
        mqtt_client.subscribe_with_callback(self.mqtt_topic, on_message)
        mqtt_client.subscribe(TICK_TOPIC)
        mqtt_client.subscribe_with_callback(TICK_TOPIC, on_tick)
        mqtt_client.subscribe(MODE_TOPIC)
        mqtt_client.subscribe_with_callback(MODE_TOPIC, on_mode)

        def on_result(client, userdata, msg):
            loop.call_soon_threadsafe(self._add_result, msg.payload.decode("utf-8"))

        def on_reset(client, userdata, msg):
            loop.call_soon_threadsafe(self._reset_stats)

        mqtt_client.subscribe(RESULT_TOPIC)
        mqtt_client.subscribe_with_callback(RESULT_TOPIC, on_result)
        mqtt_client.subscribe(RESET_TOPIC)
        mqtt_client.subscribe_with_callback(RESET_TOPIC, on_reset)
        mqtt_client.loop_start()
        self._publish_mode()  # aktuellen Modus melden, damit FUXA ihn beim Start anzeigt

    async def setup(self):
        await self.server.init()
        self.server.set_endpoint("opc.tcp://0.0.0.0:4840/haw/cps")
        self.namespace = await self.server.register_namespace(self.ns_uri)

        objects_node = self.server.nodes.objects
        ticker_node = await objects_node.add_object(
            ua.NodeId("Ticker", self.namespace), ua.QualifiedName("Ticker", self.namespace)
        )
        self.tick_variable = await ticker_node.add_variable(
            ua.NodeId("Tick", self.namespace),
            ua.QualifiedName("Tick", self.namespace),
            False,
            varianttype=ua.VariantType.Boolean,
        )
        await self.tick_variable.set_writable()

        # Anschlussleistung des Produktionssystems (Konfiguration POWER_LIMIT_W), nur lesbar,
        # damit Dashboards das Limit nicht hartkodieren muessen.
        await objects_node.add_variable(
            ua.NodeId("Anschlussleistung", self.namespace),
            ua.QualifiedName("Anschlussleistung", self.namespace),
            self.power_limit,
            varianttype=ua.VariantType.Double,
        )
        # Zuweisung (Aufgabe 3): aktueller Modus und Laenge der zentralen Queue, nur lesbar
        await objects_node.add_variable(
            ua.NodeId("Zuweisung", self.namespace),
            ua.QualifiedName("Zuweisung", self.namespace),
            self.mode,
            varianttype=ua.VariantType.String,
        )
        await objects_node.add_variable(
            ua.NodeId("ZentraleWarteschlange", self.namespace),
            ua.QualifiedName("ZentraleWarteschlange", self.namespace),
            0,
            varianttype=ua.VariantType.Int32,
        )
        # Fabrik-Werte fuer Dashboards: aktuelle Gesamtleistung und Warteschlange je Maschinentyp
        await objects_node.add_variable(
            ua.NodeId("GesamtLeistung", self.namespace),
            ua.QualifiedName("GesamtLeistung", self.namespace),
            0.0,
            varianttype=ua.VariantType.Double,
        )
        for t in TYPEN:
            await objects_node.add_variable(
                ua.NodeId(f"WarteschlangeTyp{t}", self.namespace),
                ua.QualifiedName(f"WarteschlangeTyp{t}", self.namespace),
                0,
                varianttype=ua.VariantType.Int32,
            )
        # Vergleich der Zuweisungsmodi: Vergleich/<modus>/<kennzahl>
        vergleich = await objects_node.add_object(
            ua.NodeId("Vergleich", self.namespace),
            ua.QualifiedName("Vergleich", self.namespace),
        )
        for mode in MODES:
            mode_obj = await vergleich.add_object(
                ua.NodeId(f"Vergleich.{mode}", self.namespace),
                ua.QualifiedName(mode, self.namespace),
            )
            for key, vtype in VERGLEICH_KENNZAHLEN.items():
                await mode_obj.add_variable(
                    ua.NodeId(f"Vergleich.{mode}.{key}", self.namespace),
                    ua.QualifiedName(key, self.namespace),
                    0 if vtype == ua.VariantType.Int32 else 0.0,
                    varianttype=vtype,
                )
        await self._create_model()

    async def start(self):
        await self.setup()
        await self.server.start()
        print("Server started at opc.tcp://localhost:4840/haw/cps")

        loop = asyncio.get_running_loop()
        await self._start_mqtt_wrapper(loop)
        consumer_task = asyncio.create_task(self._consume_mqtt_jobs())
        dispatch_task = asyncio.create_task(self._dispatch_loop())

        try:
            while True:
                await asyncio.sleep(1)
        finally:
            consumer_task.cancel()
            dispatch_task.cancel()
            await asyncio.gather(consumer_task, dispatch_task, return_exceptions=True)
            if self.mqtt is not None:
                for stop_name in ("loop_stop", "disconnect", "stop", "close"):
                    if hasattr(self.mqtt, stop_name):
                        fn = getattr(self.mqtt, stop_name)
                        res = fn() if callable(fn) else None
                        if asyncio.iscoroutine(res):
                            await res
            await self.server.stop()
            print("Server stopped")


if __name__ == "__main__":
    asyncio.run(OpcUaServer().start())