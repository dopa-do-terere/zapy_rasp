"""
Cliente Socket.IO para conectar este dispositivo (zapy) ao servidor ZAccess.
Escuta relay:toggle; envia relay:state-update, input:state-update e heartbeat (telemetria).
A conexão em si é mantida pelo ping nativo do Socket.IO; heartbeat é opcional/complementar.
Ref: https://github.com/Sys-Bernardo-Rodrigues/Projeto-ZAccess
"""
import base64
import json
import os
import logging
import threading
import time
from datetime import datetime, timedelta, timezone

import socketio

import face_terminals_store
import notices_store
import parcels_store
import reservations_store
import features_store
import vehicle_antennas_store
from face_agent import (
    EventsPoller,
    FaceProvisioningError,
    LocalStore,
    create_face_client,
    enforce_schedule,
    make_events_fetch,
    is_within_schedule,
    validity_state,
)
from face_agent.controlid_client import ControlIdClient
from face_agent.jpeg_fit import fit_jpeg, make_thumb
from face_agent.controlid_uhf_client import ControlIdTerminal, ControlIdUhfClient

logger = logging.getLogger(__name__)

# Ponte entre a thread do Socket.IO (run_zaccess_client, abaixo) e a thread do Flask
# (app.py) — Control iD manda evento por webhook HTTP (push do próprio terminal/antena pro
# zapy), não por poll como os outros vendors, então quem recebe é uma rota Flask, não um
# EventsPoller. "face_clients"/"uhf_clients" são os mesmos dicts de sempre (criados uma
# vez, sobrevivem a reconexões — só reapontam aqui uma vez). "emit" é reatribuído a cada
# reconexão (fecha sobre o `sio` da vez); None enquanto não há conexão ativa ainda.
_bridge: dict[str, object] = {"face_clients": None, "uhf_clients": None, "emit": None, "health": None}
# Ultimo estado de cada terminal facial (respondendo ou nao), reenviado ao servidor a cada conexao.
terminal_health: dict[str, dict] = {}


def _local_controlid_client(terminal_id: str):
    """Fallback pro webhook quando o terminal_id não está entre os que o ZAccess
    sincronizou (device:config) — cobre terminal/antena cadastrado só localmente
    (face_terminals_store/vehicle_antennas_store), sem ZAccess gerenciando. Sem cache:
    webhook não é um caminho de alta frequência, um login a mais por evento não pesa."""
    terminal = face_terminals_store.get_terminal(terminal_id)
    if terminal and terminal.get("vendor") == "controlid":
        return create_face_client(
            "controlid", host=terminal["host"], port=terminal["port"],
            username=terminal["username"], password=terminal["password"],
            https=terminal["https"], verify_tls=terminal["verify_tls"],
        )
    antenna = vehicle_antennas_store.get_antenna(terminal_id)
    if antenna:
        return ControlIdUhfClient(ControlIdTerminal(
            host=antenna["host"], port=antenna["port"],
            username=antenna["username"], password=antenna["password"],
            https=antenna["https"], verify_tls=antenna["verify_tls"],
        ))
    return None


def submit_controlid_event(terminal_id: str, payload: dict, remote_addr: str | None = None) -> None:
    """Chamado pela rota webhook em app.py quando um terminal facial OU uma antena UHF
    Control iD chama de volta (new_user_identified.fcgi — o mesmo endpoint/evento carrega
    face, cartão, qrcode ou tag UHF, diferenciados pelo campo populado no `access_log`
    correspondente; aqui só nos importa `event`/`user_id`). Resolve employee_no a partir
    do user_id numérico (o payload não manda a registration), normaliza pro formato comum
    de evento e entrega pelo mesmo caminho dos pollers (persiste local, emite
    face:identified se conectado).

    event: 3=não identificado, 6=acesso negado, 7=acesso concedido (doc oficial,
    modos-de-operacao/eventos-de-identificacao-online). Não validado contra hardware real
    ainda — como os outros clients "primeira integração real" desse repo.

    Sem assinatura documentada pelo fabricante pro lado do "servidor" (ver comentário em
    app.py), então a mitigação possível é checar se quem chamou é o próprio IP cadastrado
    pra esse terminal/antena — não impede spoofing de IP na mesma rede, mas barra qualquer
    outro host na LAN de forjar evento pra um terminal_id que não é o dele."""
    face_clients = _bridge.get("face_clients") or {}
    uhf_clients = _bridge.get("uhf_clients") or {}
    client = face_clients.get(terminal_id) or uhf_clients.get(terminal_id)
    if client is None:
        try:
            client = _local_controlid_client(terminal_id)
        except Exception as e:
            logger.warning("ZAccess: falha ao montar client local pro webhook de %s - %s", terminal_id, e)
    if not isinstance(client, (ControlIdClient, ControlIdUhfClient)):
        logger.warning("ZAccess: webhook Control iD pra terminal desconhecido/não-controlid %s", terminal_id)
        return
    if remote_addr is not None and client.terminal.host != remote_addr:
        logger.warning(
            "ZAccess: webhook Control iD pra %s veio de %s, esperado %s - ignorado",
            terminal_id, remote_addr, client.terminal.host,
        )
        return

    event_code = payload.get("event")
    user_id = payload.get("user_id")
    success = event_code == 7
    employee_no = None
    if user_id is not None and event_code in (6, 7):
        try:
            employee_no = client.find_registration_by_id(int(user_id))
        except Exception as e:
            logger.warning("ZAccess: falha ao resolver registration do user_id %s em %s - %s", user_id, terminal_id, e)

    ts = payload.get("time")
    # Control iD grava o relógio de parede local como epoch "UTC" (ver fetch_controlid_events_since).
    time_iso = datetime.fromtimestamp(int(ts), timezone.utc).replace(tzinfo=timezone(timedelta(hours=-3))).isoformat() if ts is not None else \
        datetime.now(timezone(timedelta(hours=-3))).isoformat()
    # Sem id de log no payload documentado — dedupe best-effort por timestamp+user+evento,
    # mesmo espírito pragmático do "last N records" do Intelbras XPE (não é garantia
    # absoluta contra duplicata, é o que dá pra fazer sem um id sequencial do terminal).
    # "kind" decide, lá no emit, se vira face:identified (terminalId) ou plate:identified
    # (antennaId) pro ZAccess — os dois handlers já existem em deviceSocket.js, o que faltava
    # era o zapy diferenciar em vez de mandar tudo como face:identified.
    kind = "vehicle" if isinstance(client, ControlIdUhfClient) else "face"
    event = {
        "dedupe_key": f"{terminal_id}:controlid:{ts}:{user_id}:{event_code}",
        "terminal_id": terminal_id, "employee_no": employee_no, "time": time_iso,
        "direction": "unknown", "success": success, "source": "webhook",
        "picture": None, "device_name": None, "kind": kind,
    }

    emit = _bridge.get("emit")
    if emit:
        emit([event])
    else:
        logger.warning("ZAccess: evento Control iD recebido sem conexão ativa, persistindo só localmente: %s", event)
        local_store = LocalStore()
        local_store.add_events([event])

# Versão do zapy_rasp em si (não é firmware de hardware) — mandada no handshake pra
# aparecer na coluna "Firmware" do painel ZAccess em vez do default estático '1.0.0'
# do model (Device.metadata.firmware nunca era atualizado, mostrava sempre o mesmo
# valor não importa o que estivesse rodando de verdade). Bump manual a cada release.
ZAPY_VERSION = "1.14.2"

NAMESPACE = "/devices"
HEARTBEAT_INTERVAL = 30  # telemetria periódica (liveness = ping nativo Socket.IO)
INPUT_PUSH_INTERVAL = 30 # backup: reenvio periódico; mudanças reais são enviadas na hora via callback
FACE_TERMINAL_STATUS_INTERVAL = 60  # heartbeat de saúde dos terminais faciais
SCHEDULE_ENFORCER_INTERVAL = 60     # confere agenda de horário do roster local
PICTURE_PURGE_INTERVAL = 3600       # retenção de fotos de evento (local_store.purge_pictures)
FACE_EVENTS_POLL_INTERVAL = 15      # poll de eventos de reconhecimento (face:identified)
RECONNECT_DELAY = 5
RECONNECT_MAX_DELAY = 120


HEALTH_INTERVAL = 300  # disco/banco/CPU para a tela Saúde do ZAccess


def _file_size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def collect_health(db_path: str) -> dict:
    """Saúde do Pi para `device:health-update`. Campo que não dá para ler fica de fora."""
    import shutil
    health: dict = {"version": ZAPY_VERSION}
    try:
        du = shutil.disk_usage(os.path.dirname(os.path.abspath(db_path)))
        health["disk"] = {"total": du.total, "free": du.free}
    except OSError:
        pass
    health["db"] = {"bytes": _file_size(db_path), "walBytes": _file_size(db_path + "-wal")}
    try:
        with open("/sys/class/thermal/thermal_zone0/temp") as f:
            health["cpuTemp"] = round(int(f.read().strip()) / 1000, 1)
    except (OSError, ValueError):
        pass
    try:
        mem = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":", 1)
                mem[k] = int(v.split()[0]) * 1024
        total, avail = mem["MemTotal"], mem["MemAvailable"]
        health["memoryUsage"] = {"total": total, "used": total - avail, "percent": round((total - avail) * 100 / total, 1)}
    except (OSError, KeyError, ValueError, ZeroDivisionError):
        pass
    try:
        with open("/proc/uptime") as f:
            health["uptime"] = int(float(f.read().split()[0]))
    except (OSError, ValueError, IndexError):
        pass
    # Zapy em cluster: o host grava saude e trafego do mes num JSON (ver ZAPY_HOST_STATS_FILE).
    host_file = os.environ.get("ZAPY_HOST_STATS_FILE")
    if host_file:
        try:
            with open(host_file) as f:
                health["host"] = json.load(f)
        except (OSError, ValueError):
            pass
    return health


def _state_from_value(value: bool) -> str:
    """Converte valor do relé (True/False) para estado ZAccess ('open'/'closed')."""
    return "open" if value else "closed"


def run_zaccess_client(
    server_url: str,
    serial_number: str,
    reles: dict,
    auth_token: str | None = None,
    sensores: dict | None = None,
    sensor_pins: dict | None = None,
):
    """
    Conecta ao ZAccess via Socket.IO (namespace /devices).
    Envia relay:state-update e input:state-update (sensores/botões) quando configurado.
    """
    auth = {"serialNumber": serial_number, "firmwareVersion": ZAPY_VERSION}
    if auth_token:
        auth["authToken"] = auth_token

    relay_id_by_channel: dict[int, str] = {}
    input_id_by_gpio: dict[int, str] = {}
    face_clients: dict[str, object] = {}  # terminalId -> HikvisionClient/IntelbrasClient
    uhf_clients: dict[str, ControlIdUhfClient] = {}  # antennaId -> ControlIdUhfClient
    # Roster com agenda de horário e cursor de poll de eventos — sobrevive a reconexões e
    # a restart do processo (arquivo em disco), pra schedule_enforcer/events_poller
    # funcionarem mesmo com a nuvem fora do ar.
    local_store = LocalStore()
    event_pollers: dict[str, tuple[threading.Thread, threading.Event, object]] = {}
    reconnect_delay = RECONNECT_DELAY
    _bridge["face_clients"] = face_clients  # dicts estáveis, reapontam uma vez só (ver _bridge acima)
    _bridge["uhf_clients"] = uhf_clients

    while True:
        input_push_stop = threading.Event()
        heartbeat_stop = threading.Event()
        face_status_stop = threading.Event()
        schedule_stop = threading.Event()
        session_started = time.monotonic()
        sio = socketio.Client(logger=False, engineio_logger=False)

        def emit_heartbeat() -> bool:
            """Heartbeat de aplicação (telemetria). Não substitui o ping nativo do Socket.IO."""
            if not sio.connected:
                return False
            try:
                sio.emit(
                    "heartbeat",
                    {"uptimeSec": int(time.monotonic() - session_started)},
                    namespace=NAMESPACE,
                )
                return True
            except Exception as e:
                logger.warning("ZAccess: heartbeat falhou - %s", e)
                return False

        @sio.event(namespace=NAMESPACE)
        def connect():
            nonlocal reconnect_delay, session_started
            reconnect_delay = RECONNECT_DELAY
            session_started = time.monotonic()
            logger.info("ZAccess: conectado ao servidor %s", server_url)
            emit_heartbeat()
            # Saude logo ao (re)conectar: o aviso de online no Discord espera por ela ate 10 s.
            try:
                sio.emit("device:health-update", collect_health(local_store.db_path), namespace=NAMESPACE)
            except Exception as e:
                logger.warning("ZAccess: envio de saúde falhou - %s", e)
            # Servidor perde o estado dos terminais quando o zapy cai: reenvia o que se sabe.
            for state in list(terminal_health.values()):
                try:
                    sio.emit("face:terminal-health", state, namespace=NAMESPACE)
                except Exception:
                    pass

        @sio.event(namespace=NAMESPACE)
        def connect_error(data):
            logger.warning("ZAccess: erro de conexão - %s", data)

        @sio.event(namespace=NAMESPACE)
        def disconnect():
            logger.warning("ZAccess: desconectado; reconectando em %ss...", reconnect_delay)

        @sio.event(namespace=NAMESPACE)
        def error(data):
            logger.error("ZAccess: erro do servidor - %s", data)

        def push_input_states():
            """Envia estado de todos os sensores/botões para o ZAccess (input:state-update)."""
            if not sensores or not sensor_pins or not sio.connected:
                return
            for sid, pin in sensor_pins.items():
                if sid not in sensores:
                    continue
                input_id = input_id_by_gpio.get(pin)
                if not input_id:
                    continue
                try:
                    val = getattr(sensores[sid], "value", None)
                    if val is None:
                        continue
                    state = "inactive" if val else "active"
                    sio.emit(
                        "input:state-update",
                        {"inputId": input_id, "state": state},
                        namespace=NAMESPACE,
                    )
                except Exception as e:
                    logger.debug("ZAccess: input push %s - %s", sid, e)

        def _emit_input_state(input_id: str, state: str):
            """Envia um input:state-update imediato (callback de GPIO)."""
            try:
                if sio.connected:
                    sio.emit(
                        "input:state-update",
                        {"inputId": input_id, "state": state},
                        namespace=NAMESPACE,
                    )
            except Exception:
                pass

        def _emit_identified_events(events):
            """Callback dos EventsPoller (sempre face — Hikvision/Intelbras não têm "kind") e
            do webhook Control iD (face OU antena UHF, "kind" decide) — log/auditoria, nunca
            autoriza nada (a decisão de abrir já foi tomada localmente pelo terminal/antena).
            Persiste local primeiro (alimenta o painel "Eventos" mesmo se a nuvem estiver fora
            do ar), só depois tenta emitir. Dois contratos distintos no ZAccess (deviceSocket.js):
            face:identified (terminalId) e plate:identified (antennaId) — mandar evento de
            antena como face:identified faz o ZAccess não achar o FaceTerminal e descartar."""
            local_store.add_events(events)
            for event in events:
                try:
                    if not sio.connected:
                        continue
                    if event.get("kind") == "vehicle":
                        sio.emit(
                            "plate:identified",
                            {
                                "antennaId": event["terminal_id"],
                                "employeeNo": event["employee_no"],
                                "success": event["success"],
                                "timestamp": event["time"],
                            },
                            namespace=NAMESPACE,
                        )
                    else:
                        sio.emit(
                            "face:identified",
                            {
                                "terminalId": event["terminal_id"],
                                "employeeNo": event["employee_no"],
                                "confidence": None,
                                "success": event["success"],
                                "timestamp": event["time"],
                            },
                            namespace=NAMESPACE,
                        )
                except Exception:
                    pass

        _bridge["emit"] = _emit_identified_events  # reatribuído a cada reconexão, fecha sobre o `sio` da vez

        def _emit_health(state):
            try:
                if sio.connected:
                    sio.emit("face:terminal-health", state, namespace=NAMESPACE)
            except Exception:
                pass

        _bridge["health"] = _emit_health

        def _on_health_for(tid):
            def on_health(online, erro):
                state = {"terminalId": tid, "online": bool(online), "error": erro,
                         "since": datetime.now(timezone.utc).isoformat()}
                terminal_health[tid] = state
                if online:
                    logger.info("ZAccess: terminal facial %s voltou a responder", tid)
                else:
                    logger.warning("ZAccess: terminal facial %s sem resposta - %s", tid, erro)
                send = _bridge.get("health")
                if send:
                    send(state)
            return on_health

        def _sync_event_pollers():
            """(Re)inicia um EventsPoller por terminal facial configurado, parando os que
            saíram da config (ex.: terminal removido no painel). Control iD entra por poll
            de access_logs — ver make_events_fetch."""
            # Para quem saiu da config e quem ganhou client novo (cada device:config recria os
            # clients): sem isso o poller seguia com a senha antiga depois de trocada no painel.
            # O cursor fica no local_store, entao reiniciar nao perde evento.
            for tid in list(event_pollers.keys()):
                if event_pollers[tid][2] is not face_clients.get(tid):
                    _, stop_evt, _ = event_pollers.pop(tid)
                    stop_evt.set()
                    terminal_health.pop(tid, None)

            for tid, client in face_clients.items():
                if tid in event_pollers:
                    continue
                fetch = make_events_fetch(client, tid)
                if fetch is None:
                    continue
                poller = EventsPoller(local_store, tid, fetch)
                thread, stop_evt = poller.start(_emit_identified_events, interval_seconds=FACE_EVENTS_POLL_INTERVAL,
                                                on_health=_on_health_for(tid))
                event_pollers[tid] = (thread, stop_evt, client)

        # ---- Avisos dos moradores para a portaria (Cockpit) ----
        @sio.on("notices:sync", namespace=NAMESPACE)
        def notices_sync(data):
            notices_store.replace_all((data or {}).get("notices") or [])

        @sio.on("notice:new", namespace=NAMESPACE)
        def notice_new(data):
            notices_store.upsert(data)

        @sio.on("notice:updated", namespace=NAMESPACE)
        def notice_updated(data):
            notices_store.upsert(data)

        def _ack_notice(notice_id: str, by: str) -> bool:
            if not sio.connected:
                return False
            sio.emit("notice:ack", {"noticeId": notice_id, "by": by}, namespace=NAMESPACE)
            return True

        _bridge["ack_notice"] = _ack_notice

        # ---- Encomendas (Cockpit) ----
        @sio.on("parcels:sync", namespace=NAMESPACE)
        def parcels_sync(data):
            parcels_store.replace_all(data)

        @sio.on("parcel:new", namespace=NAMESPACE)
        def parcel_new(data):
            parcels_store.upsert(data)

        @sio.on("parcel:updated", namespace=NAMESPACE)
        def parcel_updated(data):
            parcels_store.upsert(data)

        def _parcel_call(event: str, payload: dict):
            """Pede ao ZAccess e espera a resposta (ack). None = sem conexão ou sem resposta."""
            if not sio.connected:
                return None
            try:
                r = sio.call(event, payload, namespace=NAMESPACE, timeout=10)
            except Exception:  # TimeoutError do socketio ou queda no meio
                return None
            if isinstance(r, dict) and r.get("success") and isinstance(r.get("parcel"), dict):
                parcels_store.upsert(r["parcel"])
            return r if isinstance(r, dict) else None

        _bridge["parcel_call"] = _parcel_call

        # ---- Reservas de espacos (Cockpit, so leitura) ----
        @sio.on("features:sync", namespace=NAMESPACE)
        def features_sync(data):
            features_store.save((data or {}).get("features") or {})

        @sio.on("reservations:sync", namespace=NAMESPACE)
        def reservations_sync(data):
            reservations_store.replace_all((data or {}).get("reservations") or [])

        @sio.on("reservation:updated", namespace=NAMESPACE)
        def reservation_updated(data):
            reservations_store.upsert(data)
        _bridge["connected"] = lambda: bool(sio.connected)

        @sio.on("device:config", namespace=NAMESPACE)
        def device_config(data):
            relay_id_by_channel.clear()
            for r in data.get("relays") or []:
                ch = r.get("channel")
                rid = r.get("id")
                if ch is not None and rid is not None:
                    relay_id_by_channel[int(ch)] = str(rid)
            for r in data.get("relays") or []:
                if r.get("channel") is not None and r.get("name"):
                    local_store.set_terminal_name(f"door:{r['channel']}", str(r["name"]))
            input_id_by_gpio.clear()
            sid_by_gpio = {pin: sid for sid, pin in (sensor_pins or {}).items()}
            for i in data.get("inputs") or []:
                gpio = i.get("gpioPin")
                iid = i.get("id")
                if gpio is not None and iid is not None:
                    input_id_by_gpio[int(gpio)] = str(iid)
                    if i.get("name") and int(gpio) in sid_by_gpio:
                        local_store.set_terminal_name(f"sensor:{sid_by_gpio[int(gpio)]}", str(i["name"]))

            face_clients.clear()
            for t in data.get("faceTerminals") or []:
                tid = t.get("id")
                if not tid:
                    continue
                if t.get("name"):
                    # Nome vem do ZAccess (id do ZAccess, não o de face_terminals_store.py) —
                    # persiste local pro painel de Eventos conseguir exibir em vez do id cru.
                    local_store.set_terminal_name(str(tid), t["name"])
                try:
                    face_clients[str(tid)] = create_face_client(
                        t["vendor"], host=t["host"], port=t.get("port") or 80,
                        username=t["username"], password=t["password"],
                        https=bool(t.get("https")), verify_tls=t.get("rejectUnauthorized", True) is not False,
                        relay_level=t.get("relayLevel") or 0, group_id=t.get("groupId"),
                    )
                except Exception as e:
                    logger.error("ZAccess: falha ao configurar terminal facial %s - %s", tid, e)

            uhf_clients.clear()
            for a in data.get("vehicleAntennas") or []:
                aid = a.get("id")
                if not aid:
                    continue
                if a.get("name"):
                    local_store.set_terminal_name(str(aid), a["name"])
                try:
                    uhf_clients[str(aid)] = ControlIdUhfClient(
                        ControlIdTerminal(
                            host=a["host"], port=a.get("port") or 80,
                            username=a["username"], password=a["password"],
                            https=bool(a.get("https")), verify_tls=a.get("rejectUnauthorized", True) is not False,
                            group_id=a.get("groupId"),
                        ),
                        gate_output=a.get("gateOutput") or "contact",
                        door_id=a.get("doorId") or 1,
                        secbox_id=a.get("secboxId"),
                    )
                except Exception as e:
                    logger.error("ZAccess: falha ao configurar antena UHF %s - %s", aid, e)

            _sync_event_pollers()

            logger.info(
                "ZAccess: config recebida, relés: %s, inputs: %s, terminais faciais: %s, antenas UHF: %s",
                list(relay_id_by_channel.keys()), list(input_id_by_gpio.keys()), list(face_clients.keys()), list(uhf_clients.keys()),
            )
            push_input_states()
            # Callbacks: envio instantâneo ao mudar GPIO (activated=inactive, deactivated=active para ZAccess)
            if sensores and sensor_pins:
                for sid, dev in sensores.items():
                    pin = sensor_pins.get(sid)
                    input_id = input_id_by_gpio.get(pin) if pin is not None else None
                    if not input_id or not hasattr(dev, "when_activated"):
                        continue
                    iid = str(input_id)
                    try:
                        # Mantém o registro local (painel de Eventos) além de avisar o ZAccess.
                        def _changed(i, state, sensor_id=sid, closed=None):
                            _emit_input_state(i, state)
                            hook = _bridge.get("on_sensor")
                            if hook:
                                hook(sensor_id, closed)
                        dev.when_activated = lambda i=iid, s_=sid: _changed(i, "inactive", s_, True)
                        dev.when_deactivated = lambda i=iid, s_=sid: _changed(i, "active", s_, False)
                    except Exception as e:
                        logger.debug("ZAccess: callback input %s - %s", sid, e)

        pulse_timers: dict[str, threading.Timer] = {}
        pulse_timers_lock = threading.Lock()

        @sio.on("relay:toggle", namespace=NAMESPACE)
        def relay_toggle(data):
            channel = data.get("channel")
            target_state = data.get("targetState", "closed")
            relay_id = data.get("relayId")
            mode = data.get("mode") or "toggle"
            pulse_duration_ms = int(data.get("pulseDuration") or 1000)
            if channel is None:
                logger.warning("ZAccess: relay:toggle sem channel - %s", data)
                return
            key = str(channel)
            if key not in reles:
                logger.warning("ZAccess: relay:toggle canal inexistente %s", channel)
                return
            rid = str(relay_id) if relay_id else relay_id_by_channel.get(int(channel))

            def close_and_notify():
                with pulse_timers_lock:
                    pulse_timers.pop(key, None)
                if key in reles:
                    reles[key].value = False
                if rid:
                    try:
                        sio.emit(
                            "relay:state-update",
                            {"relayId": rid, "state": "closed"},
                            namespace=NAMESPACE,
                        )
                    except Exception:
                        pass
                logger.info("ZAccess: relé canal %s -> closed (fim do pulso)", channel)

            if target_state == "open" and _bridge.get("on_relay"):
                who = data.get("userName")
                _bridge["on_relay"](key, f"Aberta pelo ZAccess ({who})" if who else "Aberta pelo ZAccess (app, painel ou automação)")
            if mode == "pulse" and target_state == "open":
                with pulse_timers_lock:
                    old = pulse_timers.pop(key, None)
                    if old:
                        old.cancel()
                reles[key].value = True
                if rid:
                    try:
                        sio.emit(
                            "relay:state-update",
                            {"relayId": rid, "state": "open"},
                            namespace=NAMESPACE,
                        )
                    except Exception:
                        pass
                logger.info("ZAccess: relé canal %s -> open (pulso %s ms)", channel, pulse_duration_ms)
                t = threading.Timer(pulse_duration_ms / 1000.0, close_and_notify)
                t.daemon = True
                with pulse_timers_lock:
                    pulse_timers[key] = t
                t.start()
                return

            reles[key].value = target_state == "open"
            state = _state_from_value(reles[key].value)
            if rid:
                try:
                    sio.emit(
                        "relay:state-update",
                        {"relayId": rid, "state": state},
                        namespace=NAMESPACE,
                    )
                except Exception:
                    pass
            logger.info("ZAccess: relé canal %s -> %s", channel, state)

        def _emit_enroll_ack(person_id: str, terminal_id: str, status: str, error: str | None = None) -> bool:
            """True só se o ack foi de fato emitido (socket conectado e sem erro)."""
            try:
                if sio.connected:
                    payload = {"personId": person_id, "terminalId": terminal_id, "status": status}
                    if error:
                        payload["error"] = error
                    sio.emit("face:enroll-ack", payload, namespace=NAMESPACE)
                    return True
            except Exception:
                pass
            return False

        def _emit_card_ack(person_id: str, terminal_id: str, card_no: str, status: str, error: str | None = None):
            """Canal próprio (card:enroll-ack) — face e cartão são credenciais
            independentes no servidor (cardEnrollmentStatus separado de
            faceEnrollmentStatus), não dá pra reaproveitar face:enroll-ack aqui. Carrega
            cardNo porque uma pessoa pode ter mais de um cartão — sem isso o servidor não
            sabe a qual cartão o ack se refere."""
            try:
                if sio.connected:
                    payload = {"personId": person_id, "terminalId": terminal_id, "cardNo": card_no, "status": status}
                    if error:
                        payload["error"] = error
                    sio.emit("card:enroll-ack", payload, namespace=NAMESPACE)
            except Exception:
                pass

        @sio.on("face:enroll", namespace=NAMESPACE)
        def face_enroll(data):
            """Servidor pede pra cadastrar um rosto num terminal. Roda em thread separada
            pra não travar o processamento de outros eventos socket (enroll faz 2 chamadas
            HTTP ao terminal, pode levar alguns segundos)."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            terminal_id = str(data.get("terminalId") or "")
            name = data.get("name") or employee_no
            jpeg_b64 = data.get("jpegBase64")
            # Sem foto no evento (copyFromRoster): terminal novo, rosto copiado do roster local.
            copy = bool(data.get("copyFromRoster")) and not jpeg_b64
            if not person_id or not terminal_id or not (jpeg_b64 or copy):
                logger.warning("ZAccess: face:enroll inválido - %s", {k: v for k, v in data.items() if k != "jpegBase64"})
                return

            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: face:enroll pra terminal desconhecido %s", terminal_id)
                # Em thread separada: emitir a partir do próprio callback de recepção do
                # evento trava o ack silenciosamente (reentrância no cliente socketio,
                # validado ao vivo — sem thread, o emit nunca chega no servidor).
                threading.Thread(target=_emit_enroll_ack, args=(person_id, terminal_id, "failed", "terminal não configurado neste zapy"), daemon=True).start()
                return

            schedule = data.get("accessSchedule")

            def run():
                try:
                    jpeg = base64.b64decode(jpeg_b64) if jpeg_b64 else local_store.find_photo(employee_no)
                    if not jpeg:
                        _emit_enroll_ack(person_id, terminal_id, "failed", "sem foto deste morador no zapy para copiar")
                        return
                    # Validade por data (validFrom/validUntil): expirada nem guarda; fora da
                    # janela guarda no roster com ack pendente e o schedule_enforcer cadastra
                    # (e manda o ack "enrolled") quando a janela abrir.
                    validity = validity_state(schedule)
                    if validity == "expired":
                        logger.info("ZAccess: face:enroll de %s ignorado no terminal %s - validade expirada", name, terminal_id)
                        # Já no roster: grava o schedule novo (preserva enrolled) pro
                        # schedule_enforcer tirar do device e agendar o purge no próximo ciclo.
                        if local_store.get_roster_name(terminal_id, employee_no) is not None:
                            local_store.upsert_roster(terminal_id, employee_no, name, jpeg, schedule)
                        _emit_enroll_ack(person_id, terminal_id, "failed", "validade do acesso expirada")
                        return
                    if validity != "none" and not is_within_schedule(schedule):
                        # Sem set_enrolled(False): upsert preserva enrolled de quem já existe,
                        # então o schedule_enforcer tira do device quem estava cadastrado.
                        local_store.upsert_roster(terminal_id, employee_no, name, jpeg, schedule, pending_ack_person_id=person_id)
                        logger.info("ZAccess: rosto de %s agendado no terminal %s (fora da janela)", name, terminal_id)
                        _emit_enroll_ack(person_id, terminal_id, "scheduled")
                        return
                    client.enroll_face(employee_no, name, jpeg)
                    # Guarda no roster local (com a foto e a agenda) pra schedule_enforcer
                    # poder reaplicar sozinho, sem depender da nuvem estar no ar.
                    local_store.upsert_roster(terminal_id, employee_no, name, jpeg, schedule)
                    local_store.set_enrolled(terminal_id, employee_no, True)
                    logger.info("ZAccess: rosto de %s cadastrado no terminal %s", name, terminal_id)
                    _emit_enroll_ack(person_id, terminal_id, "enrolled")
                except Exception as e:
                    logger.error("ZAccess: falha ao cadastrar rosto de %s no terminal %s - %s", name, terminal_id, e)
                    _emit_enroll_ack(person_id, terminal_id, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("face:photos-wanted", namespace=NAMESPACE)
        def face_photos_wanted(data):
            """Banco de faciais do ZAccess: manda as fotos do roster local de quem o servidor
            ainda nao tem (rostos cadastrados antes do banco existir). So leitura do roster;
            nada muda nos terminais. Uma foto por evento, em thread propria."""
            wanted = [str(e) for e in (data or {}).get("employeeNos") or [] if e]

            def run():
                sent = 0
                for employee_no in wanted:
                    try:
                        jpeg = local_store.find_photo(employee_no)
                        if not jpeg or not sio.connected:
                            continue
                        jpeg = fit_jpeg(jpeg, 200 * 1024)
                        payload = {"employeeNo": employee_no, "jpegBase64": base64.b64encode(jpeg).decode()}
                        thumb = make_thumb(jpeg)
                        if thumb:
                            payload["thumbBase64"] = base64.b64encode(thumb).decode()
                        sio.emit("face:photo-backup", payload, namespace=NAMESPACE)
                        sent += 1
                        time.sleep(0.2)  # nao entupir o socket com dezenas de fotos de uma vez
                    except Exception as e:
                        logger.warning("ZAccess: foto de %s nao enviada ao banco de faciais - %s", employee_no, e)
                logger.info("ZAccess: %d/%d foto(s) enviada(s) ao banco de faciais", sent, len(wanted))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("face:revoke", namespace=NAMESPACE)
        def face_revoke(data):
            """Servidor pede pra remover um rosto de um terminal."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            terminal_id = str(data.get("terminalId") or "")
            if not person_id or not terminal_id:
                logger.warning("ZAccess: face:revoke inválido - %s", data)
                return

            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: face:revoke pra terminal desconhecido %s", terminal_id)
                threading.Thread(target=_emit_enroll_ack, args=(person_id, terminal_id, "failed", "terminal não configurado neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    client.delete_user_info(employee_no)
                    # Revoke explícito do servidor = remove do roster de vez (diferente do
                    # schedule_enforcer, que só desmarca "enrolled" pra poder reaplicar depois).
                    local_store.remove_roster(terminal_id, employee_no)
                    logger.info("ZAccess: rosto de %s removido do terminal %s", employee_no, terminal_id)
                    _emit_enroll_ack(person_id, terminal_id, "revoked")
                except Exception as e:
                    logger.error("ZAccess: falha ao remover rosto de %s do terminal %s - %s", employee_no, terminal_id, e)
                    _emit_enroll_ack(person_id, terminal_id, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("card:enroll", namespace=NAMESPACE)
        def card_enroll(data):
            """Servidor pede pra vincular um cartão a um terminal facial. Mesmo padrão do
            face:enroll — roda em thread separada, ack num canal próprio (card:enroll-ack)."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            terminal_id = str(data.get("terminalId") or "")
            name = data.get("name") or employee_no
            card_no = data.get("cardNo")
            if not person_id or not terminal_id or not card_no:
                logger.warning("ZAccess: card:enroll inválido - %s", data)
                return

            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: card:enroll pra terminal desconhecido %s", terminal_id)
                threading.Thread(target=_emit_card_ack, args=(person_id, terminal_id, card_no, "failed", "terminal não configurado neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    client.enroll_card(employee_no, name, card_no)
                    # Guarda no roster local de cartão pra clear-all/resync poder
                    # reaplicar sozinho depois, mesmo racional do roster de face.
                    local_store.upsert_card_roster(terminal_id, employee_no, name, card_no)
                    local_store.set_card_enrolled(terminal_id, employee_no, card_no, True)
                    logger.info("ZAccess: cartão de %s cadastrado no terminal %s", name, terminal_id)
                    _emit_card_ack(person_id, terminal_id, card_no, "enrolled")
                except Exception as e:
                    logger.error("ZAccess: falha ao cadastrar cartão de %s no terminal %s - %s", name, terminal_id, e)
                    _emit_card_ack(person_id, terminal_id, card_no, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("card:revoke", namespace=NAMESPACE)
        def card_revoke(data):
            """Servidor pede pra remover um cartão específico de um terminal facial —
            pessoa pode ter mais de um, cardNo é obrigatório pra saber qual."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            terminal_id = str(data.get("terminalId") or "")
            card_no = data.get("cardNo")
            if not person_id or not terminal_id or not card_no:
                logger.warning("ZAccess: card:revoke inválido - %s", data)
                return

            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: card:revoke pra terminal desconhecido %s", terminal_id)
                threading.Thread(target=_emit_card_ack, args=(person_id, terminal_id, card_no, "failed", "terminal não configurado neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    client.delete_card(employee_no, card_no)
                    local_store.remove_card_roster(terminal_id, employee_no, card_no)
                    logger.info("ZAccess: cartão de %s removido do terminal %s", employee_no, terminal_id)
                    _emit_card_ack(person_id, terminal_id, card_no, "revoked")
                except Exception as e:
                    logger.error("ZAccess: falha ao remover cartão de %s do terminal %s - %s", employee_no, terminal_id, e)
                    _emit_card_ack(person_id, terminal_id, card_no, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        def _emit_tag_ack(person_id: str, antenna_id: str, tag_code: str, status: str, error: str | None = None):
            try:
                if sio.connected:
                    payload = {"personId": person_id, "antennaId": antenna_id, "tagCode": tag_code, "status": status}
                    if error:
                        payload["error"] = error
                    sio.emit("tag:enroll-ack", payload, namespace=NAMESPACE)
            except Exception:
                pass

        @sio.on("tag:enroll", namespace=NAMESPACE)
        def tag_enroll(data):
            """Servidor pede pra vincular uma tag UHF a uma antena — mesmo padrão do
            card:enroll (credencial independente, ack em canal próprio)."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            antenna_id = str(data.get("antennaId") or "")
            name = data.get("name") or employee_no
            tag_code = data.get("tagCode")
            if not person_id or not antenna_id or not tag_code:
                logger.warning("ZAccess: tag:enroll inválido - %s", data)
                return

            client = uhf_clients.get(antenna_id)
            if not client:
                logger.error("ZAccess: tag:enroll pra antena desconhecida %s", antenna_id)
                threading.Thread(target=_emit_tag_ack, args=(person_id, antenna_id, tag_code, "failed", "antena não configurada neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    client.enroll_tag(employee_no, name, tag_code)
                    logger.info("ZAccess: tag UHF de %s cadastrada na antena %s", name, antenna_id)
                    _emit_tag_ack(person_id, antenna_id, tag_code, "enrolled")
                except Exception as e:
                    logger.error("ZAccess: falha ao cadastrar tag UHF de %s na antena %s - %s", name, antenna_id, e)
                    _emit_tag_ack(person_id, antenna_id, tag_code, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("tag:revoke", namespace=NAMESPACE)
        def tag_revoke(data):
            """Servidor pede pra remover uma tag UHF específica de uma antena."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            antenna_id = str(data.get("antennaId") or "")
            tag_code = data.get("tagCode")
            if not person_id or not antenna_id or not tag_code:
                logger.warning("ZAccess: tag:revoke inválido - %s", data)
                return

            client = uhf_clients.get(antenna_id)
            if not client:
                logger.error("ZAccess: tag:revoke pra antena desconhecida %s", antenna_id)
                threading.Thread(target=_emit_tag_ack, args=(person_id, antenna_id, tag_code, "failed", "antena não configurada neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    client.delete_tag(employee_no, tag_code)
                    logger.info("ZAccess: tag UHF de %s removida da antena %s", employee_no, antenna_id)
                    _emit_tag_ack(person_id, antenna_id, tag_code, "revoked")
                except Exception as e:
                    logger.error("ZAccess: falha ao remover tag UHF de %s na antena %s - %s", employee_no, antenna_id, e)
                    _emit_tag_ack(person_id, antenna_id, tag_code, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("vehicle_user:revoke", namespace=NAMESPACE)
        def vehicle_user_revoke(data):
            """Servidor pede pra apagar da antena o USUÁRIO inteiro (e toda tag/veículo
            dele nela) — usado só quando o morador inteiro é excluído no ZAccess, mesmo
            padrão decisivo do face:revoke (delete_user_info) no terminal facial. Diferente
            de tag:revoke, que tira só UMA tag e nunca mexe no usuário (pessoa pode ter
            mais de um veículo na mesma antena) — dois tipos de exclusão, não um efeito
            colateral do outro."""
            person_id = str(data.get("personId") or "")
            employee_no = str(data.get("employeeNo") or person_id)
            antenna_id = str(data.get("antennaId") or "")
            if not person_id or not antenna_id:
                logger.warning("ZAccess: vehicle_user:revoke inválido - %s", data)
                return

            client = uhf_clients.get(antenna_id)
            if not client:
                logger.error("ZAccess: vehicle_user:revoke pra antena desconhecida %s", antenna_id)
                return

            def run():
                try:
                    client.delete_user_info(employee_no)
                    logger.info("ZAccess: usuário %s removido da antena %s", employee_no, antenna_id)
                except Exception as e:
                    logger.error("ZAccess: falha ao remover usuário %s da antena %s - %s", employee_no, antenna_id, e)

            threading.Thread(target=run, daemon=True).start()

        @sio.on("gate:open", namespace=NAMESPACE)
        def gate_open(data):
            """Servidor pede abertura remota da cancela vinculada a uma antena UHF —
            comando administrativo direto, não passa pela leitura de tag. Mesmo padrão do
            face:open-door."""
            antenna_id = str(data.get("antennaId") or "")
            by_app = data.get("byApp")
            client = uhf_clients.get(antenna_id)
            if not client:
                logger.error("ZAccess: gate:open pra antena desconhecida %s", antenna_id)
                return

            def run():
                result = client.open_gate()
                try:
                    if sio.connected:
                        payload = {"antennaId": antenna_id, "status": "opened" if result.get("ok") else "failed"}
                        if not result.get("ok"):
                            payload["error"] = result.get("reason")
                        if by_app:
                            payload["byApp"] = by_app
                        sio.emit("gate:open-ack", payload, namespace=NAMESPACE)
                except Exception:
                    pass
                logger.info("ZAccess: abertura remota da antena %s -> %s", antenna_id, result)

            threading.Thread(target=run, daemon=True).start()

        @sio.on("antenna:reboot", namespace=NAMESPACE)
        def antenna_reboot(data):
            """Servidor pede reboot físico de uma antena UHF — mesmo padrão do face:reboot."""
            antenna_id = str(data.get("antennaId") or "")
            client = uhf_clients.get(antenna_id)
            if not client:
                logger.error("ZAccess: antenna:reboot pra antena desconhecida %s", antenna_id)
                return

            def run():
                result = client.reboot_terminal()
                try:
                    if sio.connected:
                        payload = {"antennaId": antenna_id, "status": "rebooted" if result.get("ok") else "failed"}
                        if not result.get("ok"):
                            payload["error"] = result.get("reason")
                        sio.emit("antenna:reboot-ack", payload, namespace=NAMESPACE)
                except Exception:
                    pass
                logger.info("ZAccess: reboot da antena %s -> %s", antenna_id, result)

            threading.Thread(target=run, daemon=True).start()

        def _clear_and_resync_terminal(terminal_id: str, client) -> dict:
            """Zera o terminal (clear_all_users) e ressincroniza a partir do roster local
            (face + cartão) — devolve o device ao estado que o ZAccess já espera, sem
            precisar reenviar foto/cartão de cada pessoa manualmente de novo. Cada entrada
            falha isoladamente (uma pessoa com problema não trava o resto do resync)."""
            if not hasattr(client, "clear_all_users"):
                raise FaceProvisioningError("clear_all_users não implementado para esse vendor")
            client.clear_all_users()

            faces_ok = faces_failed = cards_ok = cards_failed = 0
            for entry in local_store.list_by_terminal(terminal_id):
                try:
                    client.enroll_face(entry.employee_no, entry.name, entry.jpeg)
                    faces_ok += 1
                except Exception as e:
                    logger.error("ZAccess: resync falhou pra face de %s no terminal %s - %s", entry.employee_no, terminal_id, e)
                    faces_failed += 1
            for entry in local_store.list_card_by_terminal(terminal_id):
                try:
                    client.enroll_card(entry.employee_no, entry.name, entry.card_no)
                    cards_ok += 1
                except Exception as e:
                    logger.error("ZAccess: resync falhou pro cartão de %s no terminal %s - %s", entry.employee_no, terminal_id, e)
                    cards_failed += 1
            return {"facesResynced": faces_ok, "facesFailed": faces_failed, "cardsResynced": cards_ok, "cardsFailed": cards_failed}

        def _emit_clear_all_ack(terminal_id: str, status: str, error: str | None = None, counts: dict | None = None):
            try:
                if sio.connected:
                    payload = {"terminalId": terminal_id, "status": status}
                    if error:
                        payload["error"] = error
                    if counts:
                        payload.update(counts)
                    sio.emit("face:clear-all-ack", payload, namespace=NAMESPACE)
            except Exception:
                pass

        @sio.on("face:clear-all", namespace=NAMESPACE)
        def face_clear_all(data):
            """Servidor pede pra zerar um terminal e ressincronizar do roster local
            (face + cartão) — ex.: terminal trocado/resetado em campo, ou saiu de
            sincronia com o que o ZAccess acha que está cadastrado."""
            terminal_id = str(data.get("terminalId") or "")
            if not terminal_id:
                logger.warning("ZAccess: face:clear-all inválido - %s", data)
                return

            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: face:clear-all pra terminal desconhecido %s", terminal_id)
                threading.Thread(target=_emit_clear_all_ack, args=(terminal_id, "failed", "terminal não configurado neste zapy"), daemon=True).start()
                return

            def run():
                try:
                    counts = _clear_and_resync_terminal(terminal_id, client)
                    logger.info("ZAccess: terminal %s zerado e ressincronizado -> %s", terminal_id, counts)
                    _emit_clear_all_ack(terminal_id, "done", None, counts)
                except Exception as e:
                    logger.error("ZAccess: falha ao zerar/ressincronizar terminal %s - %s", terminal_id, e)
                    _emit_clear_all_ack(terminal_id, "failed", str(e))

            threading.Thread(target=run, daemon=True).start()

        @sio.on("face:open-door", namespace=NAMESPACE)
        def face_open_door(data):
            """Servidor pede abertura remota da porta vinculada a um terminal facial —
            comando administrativo direto, não passa pelo reconhecimento facial."""
            terminal_id = str(data.get("terminalId") or "")
            by_app = data.get("byApp")
            by_user_id = data.get("byUserId")
            by_location_user_id = data.get("byLocationUserId")
            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: face:open-door pra terminal desconhecido %s", terminal_id)
                return

            def run():
                result = client.open_door()
                try:
                    if sio.connected:
                        payload = {"terminalId": terminal_id, "status": "opened" if result.get("ok") else "failed"}
                        if not result.get("ok"):
                            payload["error"] = result.get("reason")
                        # Ecoa quem pediu (só o servidor sabe, veio no evento) — o handler do
                        # ack usa isso pra logar com o nome de quem abriu (byApp) e popular a
                        # referência de verdade no ActivityLog (byUserId/byLocationUserId), em
                        # vez de genérico.
                        if by_app:
                            payload["byApp"] = by_app
                        if by_user_id:
                            payload["byUserId"] = by_user_id
                        if by_location_user_id:
                            payload["byLocationUserId"] = by_location_user_id
                        sio.emit("face:open-door-ack", payload, namespace=NAMESPACE)
                except Exception:
                    pass
                logger.info("ZAccess: abertura remota do terminal %s -> %s", terminal_id, result)

                if result.get("ok"):
                    # Mesmo tratamento do cockpit (app.py) — sem isso a abertura pedida pelo
                    # ZAccess (painel ou app) fica invisível no /eventos local: não passa por
                    # reconhecimento, não gera AcsEvent/doorlog nenhum pra poller pegar.
                    now = datetime.now(timezone(timedelta(hours=-3)))
                    capture_snapshot = getattr(client, "capture_snapshot", None)
                    label = f"Liberado via ZAccess ({by_app})" if by_app else "Liberado via ZAccess"
                    local_store.add_events([{
                        "dedupe_key": f"{terminal_id}:zaccess-open:{now.strftime('%Y%m%dT%H%M%S%f')}",
                        "terminal_id": terminal_id, "employee_no": None, "time": now.isoformat(),
                        "direction": "unknown", "success": True, "source": "zaccess",
                        "picture": capture_snapshot() if capture_snapshot else None,
                        "device_name": label,
                    }])

            threading.Thread(target=run, daemon=True).start()

        @sio.on("face:reboot", namespace=NAMESPACE)
        def face_reboot(data):
            """Servidor pede reboot físico de um terminal facial."""
            terminal_id = str(data.get("terminalId") or "")
            client = face_clients.get(terminal_id)
            if not client:
                logger.error("ZAccess: face:reboot pra terminal desconhecido %s", terminal_id)
                return

            def run():
                result = client.reboot_terminal()
                try:
                    if sio.connected:
                        payload = {"terminalId": terminal_id, "status": "rebooted" if result.get("ok") else "failed"}
                        if not result.get("ok"):
                            payload["error"] = result.get("reason")
                        sio.emit("face:reboot-ack", payload, namespace=NAMESPACE)
                except Exception:
                    pass
                logger.info("ZAccess: reboot do terminal %s -> %s", terminal_id, result)

            threading.Thread(target=run, daemon=True).start()

        def face_terminal_status_loop():
            """Heartbeat de saúde dos terminais faciais e antenas UHF — só os que têm
            check_health (todos os vendors atuais têm)."""
            while not face_status_stop.is_set():
                if face_status_stop.wait(timeout=FACE_TERMINAL_STATUS_INTERVAL):
                    break
                if not sio.connected:
                    continue
                for terminal_id, client in list(face_clients.items()):
                    if not hasattr(client, "check_health"):
                        continue
                    try:
                        client.check_health()
                        status = "online"
                    except Exception:
                        status = "offline"
                    try:
                        sio.emit(
                            "face:terminal-status",
                            {"terminalId": terminal_id, "status": status, "lastSeen": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                            namespace=NAMESPACE,
                        )
                    except Exception:
                        pass
                for antenna_id, client in list(uhf_clients.items()):
                    try:
                        client.check_health()
                        status = "online"
                    except Exception:
                        status = "offline"
                    try:
                        sio.emit(
                            "antenna:status",
                            {"antennaId": antenna_id, "status": status, "lastSeen": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                            namespace=NAMESPACE,
                        )
                    except Exception:
                        pass

        def schedule_enforcer_loop():
            """Aplica a agenda de horário do roster local — funciona mesmo com a nuvem fora
            do ar, porque só depende do que já foi persistido em enroll (ver face_enroll).
            De carona, roda a retenção de fotos de evento no máximo 1x por hora."""
            last_purge = None
            while not schedule_stop.is_set():
                if schedule_stop.wait(timeout=SCHEDULE_ENFORCER_INTERVAL):
                    break
                for terminal_id, client in list(face_clients.items()):
                    try:
                        enforce_schedule(
                            client, local_store, terminal_id, terminal_id,
                            on_enrolled=lambda pid, tid: _emit_enroll_ack(pid, tid, "enrolled"),
                        )
                    except Exception:
                        logger.exception("ZAccess: falha no schedule_enforcer do terminal %s", terminal_id)
                if last_purge is None or time.monotonic() - last_purge >= PICTURE_PURGE_INTERVAL:
                    last_purge = time.monotonic()
                    try:
                        logger.info("ZAccess: retenção de fotos de evento - %s", local_store.purge_pictures())
                    except Exception:
                        logger.exception("ZAccess: falha na retenção de fotos de evento")
                    try:
                        logger.info("ZAccess: checkpoint do banco local - %s", local_store.checkpoint())
                    except Exception:
                        logger.exception("ZAccess: falha no checkpoint do banco local")

        def heartbeat_loop():
            last_health = time.monotonic()  # a primeira sai no connect()
            while not heartbeat_stop.is_set():
                if not sio.connected:
                    if heartbeat_stop.wait(timeout=HEARTBEAT_INTERVAL):
                        break
                    continue
                if time.monotonic() - last_health >= HEALTH_INTERVAL:
                    last_health = time.monotonic()
                    try:
                        sio.emit("device:health-update", collect_health(local_store.db_path), namespace=NAMESPACE)
                    except Exception as e:
                        logger.warning("ZAccess: envio de saúde falhou - %s", e)
                if heartbeat_stop.wait(timeout=HEARTBEAT_INTERVAL):
                    break
                emit_heartbeat()

        def input_push_loop():
            """Envia estado dos inputs a cada INPUT_PUSH_INTERVAL."""
            while not input_push_stop.is_set():
                if input_push_stop.wait(timeout=INPUT_PUSH_INTERVAL):
                    break
                if not sio.connected:
                    continue
                push_input_states()

        try:
            sio.connect(
                server_url,
                auth=auth,
                namespaces=[NAMESPACE],
                transports=["websocket", "polling"],
            )
            t = threading.Thread(target=heartbeat_loop, daemon=True)
            t.start()
            if sensores and sensor_pins:
                t_in = threading.Thread(target=input_push_loop, daemon=True)
                t_in.start()
            t_face = threading.Thread(target=face_terminal_status_loop, daemon=True)
            t_face.start()
            t_schedule = threading.Thread(target=schedule_enforcer_loop, daemon=True)
            t_schedule.start()
            sio.wait()
        except Exception as e:
            logger.warning("ZAccess: conexão encerrada - %s", e)
        finally:
            heartbeat_stop.set()
            input_push_stop.set()
            face_status_stop.set()
            schedule_stop.set()
            for _, stop_evt, _ in event_pollers.values():
                stop_evt.set()
            event_pollers.clear()
            if sio.connected:
                try:
                    sio.disconnect()
                except Exception:
                    pass

        logger.info("ZAccess: reconectando em %ss...", reconnect_delay)
        time.sleep(reconnect_delay)
        reconnect_delay = min(reconnect_delay * 2, RECONNECT_MAX_DELAY)


def start_zaccess_client_in_background(
    reles: dict,
    sensores: dict | None = None,
    sensor_pins: dict | None = None,
) -> threading.Thread | None:
    """
    Inicia o cliente ZAccess em uma thread daemon.
    Se sensores e sensor_pins forem passados, envia input:state-update para o ZAccess.
    """
    url = os.environ.get("ZACCESS_SERVER_URL", "").strip()
    serial = os.environ.get("ZACCESS_DEVICE_SERIAL", "").strip()
    if not url or not serial:
        logger.info(
            "ZAccess: não configurado (ZACCESS_SERVER_URL e ZACCESS_DEVICE_SERIAL necessários)"
        )
        return None
    token = os.environ.get("ZACCESS_DEVICE_TOKEN", "").strip() or None

    def run():
        run_zaccess_client(
            url, serial, reles,
            auth_token=token,
            sensores=sensores,
            sensor_pins=sensor_pins,
        )

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    logger.info("ZAccess: cliente iniciado em background -> %s", url)
    return thread
