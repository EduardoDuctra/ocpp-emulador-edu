import logging
import asyncio
from random import randint

from ocpp.v16 import ChargePoint as Cp
from ocpp.v16 import call, call_result
from ocpp.routing import on
from ocpp.v16.enums import *

from repositories.charger_repository import ChargerRepository
from repositories.config_repository import ConfigRepository
from utils.get_configuration_format import GetConfigurationFormat
from utils.meter_value_format import MeterValueFormat, get_current_value, get_current_utc
from models.enums.charger_status import ChargerStatus
from .charger_manager import charger_manager


class ChargePoint(Cp):
    def __init__(self, id, websocket):
        super().__init__(id, websocket)

        self.heartbeat_task = None
        self._boot_lock = asyncio.Lock()

        config_env = ConfigRepository.get_config()
        self.initial_soc = config_env.initial_soc
        self.final_soc = config_env.final_soc
        self.automatic_charger = config_env.automatic_charger
        self.local_start_id_tag = config_env.id_tag
        self.charger_loop = config_env.charger_loop
        self.send_meter_values = config_env.send_meter_values
        self.no_consumption = config_env.no_consumption
        self.idle_fee = config_env.idle_fee
        self.idle_time = config_env.idle_time

        self.connector_ids = [1, 2, 3]

        self.connector_states = {
            connector_id: {
                "status": ChargerStatus.available.value,
                "soc": 0,
                "energy_register": 0,
                "voltage": 0,
                "current": 0,
                "transaction_id": 0,
                "stop_flag": False,
                "meter_value_task": None,
            }
            for connector_id in self.connector_ids
        }

    async def safe_call(self, request, timeout=15):
        try:
            return await asyncio.wait_for(self.call(request), timeout=timeout)
        except asyncio.TimeoutError:
            logging.warning(f"[{self.id}] Timeout enviando {request.__class__.__name__}")
        except Exception as e:
            logging.error(f"[{self.id}] Erro ao enviar {request.__class__.__name__}: {e}")
        return None

    def _get_state(self, connector_id: int):
        if connector_id not in self.connector_states:
            raise ValueError(f"Conector inválido: {connector_id}")
        return self.connector_states[connector_id]

    def _find_connector_by_transaction_id(self, transaction_id: int):
        for connector_id, state in self.connector_states.items():
            if state["transaction_id"] == int(transaction_id):
                return connector_id
        return None

    async def _cancel_meter_task(self, connector_id: int):
        state = self._get_state(connector_id)
        task = state["meter_value_task"]

        if task and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=1)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                logging.info(f"[{self.id}] MeterValue task do conector {connector_id} finalizada.")
            except Exception as e:
                logging.error(f"[{self.id}] Erro ao finalizar task do conector {connector_id}: {e}")

        state["meter_value_task"] = None

    async def send_boot_notification(self, max_retries=5, reset_charger=False, charging=False):
        async with self._boot_lock:
            retries = 0

            while retries < max_retries:
                request = call.BootNotificationPayload(
                    charge_point_model="Voltta Charger",
                    charge_point_vendor="Emobility Voltta",
                    charge_box_serial_number="CBX-24A1Z0-00123",
                    charge_point_serial_number="CP-ABBEVC-00123",
                    firmware_version="v1.2.4-build-0925",
                    iccid="8945001202234567890",
                    imsi="724059876543210",
                    meter_serial_number="MTR-ELSTER-998877",
                    meter_type="SmartMeter-EM340"
                )

                response = await self.safe_call(request)
                if not response:
                    retries += 1
                    await asyncio.sleep(3)
                    continue

                if response.status == RegistrationStatus.accepted:
                    try:
                        charger = ChargerRepository.find_charger(self.id)
                        if charger is None:
                            ChargerRepository.add_charger(self.id, ChargerStatus.available.value)

                        charger_manager.add_charger(self.id, self)
                    except Exception as e:
                        logging.error(f"[{self.id}] Erro ao registrar carregador: {e}")

                    await asyncio.sleep(2)

                    if not charging:
                        await self.send_status_notification()

                    if reset_charger and charging:
                        for connector_id, state in self.connector_states.items():
                            if state["transaction_id"]:
                                asyncio.create_task(
                                    self.send_stop_transaction(
                                        transaction_id=state["transaction_id"],
                                        connector_id=connector_id,
                                        reason=Reason.hard_reset
                                    )
                                )

                    if self.automatic_charger:
                        await asyncio.sleep(5)
                        for connector_id in self.connector_ids:
                            asyncio.create_task(self.send_start_transaction(connector_id=connector_id))

                    await asyncio.sleep(response.interval)

                    if not self.heartbeat_task or self.heartbeat_task.done():
                        self.heartbeat_task = asyncio.create_task(
                            self.send_heartbeat(response.interval)
                        )
                    return

                elif response.status == RegistrationStatus.rejected:
                    retries += 1
                    logging.info(f"[{self.id}] Conexão rejeitada. Tentando novamente...")
                    await asyncio.sleep(response.interval)
                else:
                    logging.warning(f"[{self.id}] Status desconhecido na BootNotification.")
                    break

            logging.error(f"[{self.id}] Máximo de tentativas atingido. Falha ao conectar.")

    async def send_heartbeat(self, heartbeat_interval: int):
        try:
            while True:
                if self.charger_loop:
                    for connector_id, state in self.connector_states.items():
                        if state["status"] == ChargerStatus.available.value:
                            asyncio.create_task(
                                self.send_start_transaction(connector_id=connector_id)
                            )

                request = call.HeartbeatPayload()
                await self.safe_call(request)
                await asyncio.sleep(heartbeat_interval)

        except asyncio.CancelledError:
            logging.info(f"[{self.id}] Heartbeat cancelado.")
            raise
        except Exception as e:
            logging.error(f"[{self.id}] Erro no heartbeat: {e}")

    async def send_status_notification(self, connector_id=None):
        try:
            connector_ids = self.connector_ids if connector_id is None else [connector_id]

            for cid in connector_ids:
                state = self._get_state(cid)

                request = call.StatusNotificationPayload(
                    connector_id=cid,
                    error_code=ChargePointErrorCode.no_error,
                    status=state["status"]
                )
                await self.safe_call(request)

        except Exception as e:
            logging.error(f"[{self.id}] Erro no StatusNotification: {e}")

    async def send_meter_value(self, connector_id: int):
        await asyncio.sleep(0)

        try:
            state = self._get_state(connector_id)

            while True:
                if state["stop_flag"]:
                    logging.info(f"[{self.id}] Stop flag ativada — encerrando MeterValues do conector {connector_id}.")
                    break

                config = ConfigRepository.get_config()
                energy_register = state["energy_register"]
                soc = state["soc"]

                voltage = 0
                current = 0
                if not self.no_consumption:
                    voltage = randint(380, 390)
                    current = get_current_value(soc)

                if soc == self.initial_soc:
                    state["voltage"] = voltage
                    state["current"] = current
                    state["energy_register"] = energy_register
                    state["soc"] = soc
                    state["status"] = ChargerStatus.charging.value

                    await self.send_status_notification(connector_id)
                    await asyncio.sleep(2)

                    request = call.MeterValuesPayload(
                        connector_id=connector_id,
                        meter_value=MeterValueFormat.init_sampled_meter_value(
                            None,
                            energy_register,
                            soc
                        ),
                        transaction_id=int(state["transaction_id"]),
                    )
                    await self.safe_call(request)

                    state["soc"] += 1
                    await asyncio.sleep(config.meter_value_interval)

                elif self.initial_soc < soc < self.final_soc:
                    if not self.no_consumption:
                        energy_register += randint(760, 820)

                    request = call.MeterValuesPayload(
                        connector_id=connector_id,
                        meter_value=MeterValueFormat.sampled_meter_value(
                            current,
                            energy_register,
                            voltage,
                            soc
                        ),
                        transaction_id=int(state["transaction_id"]),
                    )
                    await self.safe_call(request)

                    state["voltage"] = voltage
                    state["current"] = current
                    state["energy_register"] = energy_register
                    state["soc"] += 1

                    await asyncio.sleep(config.meter_value_interval)

                elif soc >= self.final_soc:
                    asyncio.create_task(
                        self.send_stop_transaction(
                            transaction_id=state["transaction_id"],
                            connector_id=connector_id,
                            reason=Reason.local
                        )
                    )
                    break
                else:
                    await asyncio.sleep(config.meter_value_interval)

        except asyncio.CancelledError:
            logging.info(f"[{self.id}] MeterValue task do conector {connector_id} cancelada.")
            raise
        except Exception as e:
            logging.error(f"[{self.id}] Erro em send_meter_value do conector {connector_id}: {e}")

    async def send_stop_transaction(self, transaction_id, connector_id=None, status=None, reason=None):
        try:
            if connector_id is None:
                connector_id = self._find_connector_by_transaction_id(transaction_id)

            if connector_id is None:
                logging.warning(f"[{self.id}] Nenhum conector encontrado para transaction_id={transaction_id}.")
                return

            state = self._get_state(connector_id)
            state["stop_flag"] = True

            if (
                state["status"] != ChargerStatus.charging.value
                and state["status"] != ChargerStatus.preparing.value
            ):
                logging.warning(f"[{self.id}] Tentativa de parar transação inexistente no conector {connector_id}.")
                return

            if state["transaction_id"] != int(transaction_id):
                logging.warning(f"[{self.id}] transaction_id divergente no conector {connector_id}.")
                return

            asyncio.create_task(
                self.send_final_meter_value(
                    transaction_id=transaction_id,
                    connector_id=connector_id,
                    status=status,
                    reason=reason or Reason.other
                )
            )

        except Exception as e:
            logging.error(f"[{self.id}] Erro ao parar transação: {e}")

    async def send_final_meter_value(self, transaction_id, connector_id: int, status=None, reason=Reason.local):
        try:
            state = self._get_state(connector_id)

            request = call.MeterValuesPayload(
                connector_id=connector_id,
                meter_value=MeterValueFormat.end_sampled_meter_value(
                    None,
                    state["voltage"],
                    state["energy_register"],
                    state["soc"]
                ),
                transaction_id=int(transaction_id),
            )
            await self.safe_call(request)

            new_status = status or ChargerStatus.finishing.value
            state["status"] = new_status

            await asyncio.sleep(2)
            await self.send_status_notification(connector_id)

            await asyncio.sleep(2)
            request = call.StopTransactionPayload(
                transaction_id=transaction_id,
                meter_stop=state["energy_register"],
                timestamp=str(get_current_utc()),
                reason=reason
            )
            await self.safe_call(request)

            final_status = (
                ChargerStatus.available.value
                if not self.idle_fee
                else ChargerStatus.finishing.value
            )

            state["voltage"] = 0
            state["current"] = 0
            state["soc"] = 0
            state["transaction_id"] = 0
            state["status"] = final_status
            state["stop_flag"] = False

            if not self.idle_fee:
                await self.send_status_notification(connector_id)
            else:
                await asyncio.sleep(self.idle_time)
                state["status"] = ChargerStatus.available.value
                await self.send_status_notification(connector_id)

        except Exception as e:
            logging.error(f"[{self.id}] Erro no send_final_meter_value do conector {connector_id}: {e}")
        finally:
            await self._cancel_meter_task(connector_id)

    async def send_start_transaction(self, connector_id: int, id_tag=None):
        try:
            state = self._get_state(connector_id)

            if state["status"] == ChargerStatus.charging.value:
                logging.info(f"[{self.id}] Conector {connector_id} já está carregando.")
                return

            state["stop_flag"] = False
            id_tag = id_tag or self.local_start_id_tag

            request = call.StartTransactionPayload(
                connector_id=connector_id,
                meter_start=state["energy_register"],
                timestamp=str(get_current_utc()),
                id_tag=id_tag
            )
            response = await self.safe_call(request)
            if not response:
                return

            if response.id_tag_info["status"] == "Accepted":
                state["soc"] = self.initial_soc
                state["transaction_id"] = response.transaction_id
                state["status"] = ChargerStatus.preparing.value

                await asyncio.sleep(2)
                await self.send_status_notification(connector_id)

                if self.send_meter_values:
                    task = state["meter_value_task"]
                    if not task or task.done():
                        state["meter_value_task"] = asyncio.create_task(
                            self.send_meter_value(connector_id)
                        )
                else:
                    state["status"] = ChargerStatus.charging.value
                    await asyncio.sleep(2)
                    await self.send_status_notification(connector_id)

        except Exception as e:
            logging.error(f"[{self.id}] Erro no start transaction do conector {connector_id}: {e}")

    @on(Action.RemoteStartTransaction)
    async def on_remote_start_transaction(self, id_tag, connector_id):
        try:
            connector_id = connector_id or 1
            state = self._get_state(connector_id)

            if state["status"] == ChargerStatus.charging.value:
                return call_result.RemoteStartTransactionPayload(
                    status=RemoteStartStopStatus.rejected
                )

            asyncio.create_task(
                self.send_start_transaction(connector_id=connector_id, id_tag=id_tag)
            )
            return call_result.RemoteStartTransactionPayload(
                status=RemoteStartStopStatus.accepted
            )
        except Exception as e:
            logging.error(f"[{self.id}] Erro no RemoteStartTransaction: {e}")
            return call_result.RemoteStartTransactionPayload(
                status=RemoteStartStopStatus.rejected
            )

    @on(Action.RemoteStopTransaction)
    async def on_remote_stop_transaction(self, transaction_id):
        try:
            connector_id = self._find_connector_by_transaction_id(transaction_id)
            if connector_id is None:
                return call_result.RemoteStopTransactionPayload(
                    status=RemoteStartStopStatus.rejected
                )

            asyncio.create_task(
                self.send_stop_transaction(
                    transaction_id=transaction_id,
                    connector_id=connector_id,
                    reason=Reason.remote
                )
            )
            return call_result.RemoteStopTransactionPayload(
                status=RemoteStartStopStatus.accepted
            )
        except Exception as e:
            logging.error(f"[{self.id}] Erro no RemoteStopTransaction: {e}")
            return call_result.RemoteStopTransactionPayload(
                status=RemoteStartStopStatus.rejected
            )

    @on(Action.TriggerMessage)
    async def on_trigger_message(self, requested_message, **kwargs):
        valid_msgs = {"StatusNotification", "BootNotification"}
        if requested_message in valid_msgs:
            asyncio.create_task(self.send_trigger_message(requested_message))
            return call_result.TriggerMessagePayload(status=TriggerMessageStatus.accepted)
        return call_result.TriggerMessagePayload(status=TriggerMessageStatus.not_implemented)

    async def send_trigger_message(self, requested_message):
        await asyncio.sleep(2)
        try:
            if requested_message == "BootNotification":
                await self.safe_call(call.BootNotificationPayload(
                    charge_point_model="Voltta Charger",
                    charge_point_vendor="Emobility Voltta"
                ))
            elif requested_message == "StatusNotification":
                await self.send_status_notification()
        except Exception as e:
            logging.error(f"[{self.id}] Erro no TriggerMessage: {e}")

    @on(Action.GetConfiguration)
    async def on_get_configuration(self, **kwargs):
        try:
            configurations = GetConfigurationFormat.get_configuration()
            requested_keys = kwargs.get("key", [])
            configuration_key = []
            unknown_key = []

            if not requested_keys:
                configuration_key = configurations
            else:
                for key in requested_keys:
                    found = next((c for c in configurations if c["key"] == key), None)
                    if found:
                        configuration_key.append(found)
                    else:
                        unknown_key.append(key)

            return call_result.GetConfigurationPayload(
                configuration_key=configuration_key,
                unknown_key=unknown_key
            )
        except Exception as e:
            logging.error(f"[{self.id}] Erro no GetConfiguration: {e}")
            return call_result.GetConfigurationPayload(
                configuration_key=[],
                unknown_key=[]
            )

    @on(Action.Reset)
    async def on_reset(self, type):
        try:
            if type not in [e.value for e in ResetType]:
                return call_result.ResetPayload(status=ResetStatus.rejected)

            algum_carregando = any(
                state["status"] == ChargerStatus.charging.value
                for state in self.connector_states.values()
            )

            if algum_carregando:
                asyncio.create_task(
                    self.send_boot_notification(reset_charger=True, charging=True)
                )
            else:
                asyncio.create_task(
                    self.send_boot_notification(reset_charger=True)
                )

            return call_result.ResetPayload(status=ResetStatus.accepted)
        except Exception as e:
            logging.error(f"[{self.id}] Erro no Reset: {e}")
            return call_result.ResetPayload(status=ResetStatus.rejected)

    @on(Action.UnlockConnector)
    async def on_unlock_connector(self, connector_id: int):
        logging.info(f"[{self.id}] UnlockConnector solicitado para conector {connector_id}")
        return call_result.UnlockConnectorPayload(status=UnlockStatus.unlocked)

    @on(Action.ChangeAvailability)
    async def on_change_availability(self, connector_id: int, type: AvailabilityType):
        try:
            logging.info(f"[{self.id}] ChangeAvailability solicitado: conector={connector_id}, tipo={type}")

            if connector_id == 0:
                connector_ids = self.connector_ids
            else:
                connector_ids = [connector_id]

            for cid in connector_ids:
                state = self._get_state(cid)

                if state["status"] == ChargerStatus.charging.value:
                    logging.info(f"[{self.id}] Conector {cid} carregando — mudança agendada.")
                    return call_result.ChangeAvailabilityPayload(
                        status=AvailabilityStatus.scheduled
                    )

            for cid in connector_ids:
                state = self._get_state(cid)
                if type == AvailabilityType.inoperative:
                    state["status"] = ChargerStatus.unavailable.value
                else:
                    state["status"] = ChargerStatus.available.value

                asyncio.create_task(self.send_status_notification(cid))

            return call_result.ChangeAvailabilityPayload(
                status=AvailabilityStatus.accepted
            )
        except Exception as e:
            logging.error(f"[{self.id}] Erro no ChangeAvailability: {e}")
            return call_result.ChangeAvailabilityPayload(
                status=AvailabilityStatus.rejected
            )