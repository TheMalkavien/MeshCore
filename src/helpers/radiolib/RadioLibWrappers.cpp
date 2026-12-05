
#define RADIOLIB_STATIC_ONLY 1
#include "RadioLibWrappers.h"

#define STATE_IDLE       0
#define STATE_RX         1
#define STATE_TX_WAIT    3
#define STATE_TX_DONE    4
#define STATE_INT_READY 16

#define NUM_NOISE_FLOOR_SAMPLES  64
#define MIN_NOISE_FLOOR_SAMPLES  12       // enough to publish a floor from a starved batch
#define SAMPLING_THRESHOLD  14
#define NOISE_FLOOR_BATCH_TIMEOUT  30000  // ms a single calibration batch may take

#define NF_CALIB_INTERVAL_MS 60000UL
#define NF_CALIB_TIMEOUT_MS 5000UL
#define NF_CALIB_SETTLE_MS 20UL

static volatile uint8_t state = STATE_IDLE;
static RadioLibWrapper* g_wrapper_for_sleep = nullptr;

// Optional board hooks for platforms that idle the MCU between radio events while
// RadioLib owns the DIO1 interrupt callback. All three are weak no-ops by default.
extern "C" void meshcore_on_lora_dio1_irq(void) __attribute__((weak));
extern "C" void meshcore_on_lora_dio1_irq(void) {
}
extern "C" bool meshcore_radio_irq_pending(void) __attribute__((weak));
extern "C" bool meshcore_radio_irq_pending(void) {
  return (state & STATE_INT_READY) != 0;
}
extern "C" bool meshcore_radio_prepare_for_sleep(void) __attribute__((weak));
extern "C" bool meshcore_radio_prepare_for_sleep(void) {
  return g_wrapper_for_sleep ? g_wrapper_for_sleep->prepareForSleep() : false;
}

// this function is called when a complete packet
// is transmitted by the module
static
#if defined(ESP8266) || defined(ESP32)
  ICACHE_RAM_ATTR
#endif
void setFlag(void) {
  // we sent a packet, set the flag
  state |= STATE_INT_READY;
  meshcore_on_lora_dio1_irq();
}

void RadioLibWrapper::begin() {
  g_wrapper_for_sleep = this;
  _radio->setPacketReceivedAction(setFlag);  // this is also SentComplete interrupt
  _preamble_sf = getSpreadingFactor();
  _radio->setPreambleLength(preambleLengthForSF(_preamble_sf)); // longer preamble for lower SF improves reliability
  state = STATE_IDLE;

  if (_board->getStartupReason() == BD_STARTUP_RX_PACKET) {  // received a LoRa packet (while in deep sleep)
    setFlag(); // LoRa packet is already received
  }

  _noise_floor = 0;
  _threshold = 0;
  _cad_enabled = false;
  _mid_packet = false;

  // start average out some samples
  startFloorBatch();
}

void RadioLibWrapper::startFloorBatch() {
  _num_floor_samples = 0;
  _floor_sample_sum = 0;
  _floor_batch_start = millis();
}

void RadioLibWrapper::publishNoiseFloor() {
  if (_num_floor_samples == 0) return;

  int32_t nf = _floor_sample_sum / (int32_t)_num_floor_samples;
  if (nf < -120) {
    nf = -120;    // clamp to lower bound of -120dBi
  }
  _noise_floor = (int16_t)nf;
  _floor_unfiltered = false;
  _floor_sample_sum = 0;

  #ifdef MESH_DEBUG_NOISE_FLOOR
  MESH_DEBUG_PRINTLN("RadioLibWrapper: noise_floor = %d (%d samples)", (int)_noise_floor,
                     (int)_num_floor_samples);
  #endif
}

uint32_t RadioLibWrapper::getRngSeed() {
  return _radio->random(0x7FFFFFFF);
}

void RadioLibWrapper::setTxPower(int8_t dbm) {
#if defined(USE_LR2021)
  idle();
#endif
  prepareForRadioConfig();
  _radio->setOutputPower(dbm);
}

void RadioLibWrapper::idle() {
  if (_rx_ps_armed) stopReceiveDutyCycle();
  _radio->standby();
  state = STATE_IDLE;   // need another startReceive()
}

void RadioLibWrapper::powerOff() {
  if (_rx_ps_armed) stopReceiveDutyCycle();
  _radio->sleep();
  state = STATE_IDLE;
}

void RadioLibWrapper::triggerNoiseFloorCalibrate(int threshold) {
  _threshold = threshold;

  // While the receiver is duty-cycled nothing samples in the background (the chip is asleep
  // most of the time), so a batch started here could only starve. The periodic RXPS
  // calibration, which leaves the duty cycle to sample, is the one source of the floor in
  // that mode and runs its own batch: leave it alone. The same goes for the short gaps
  // (transmit, RX restart) in which the duty cycle is merely not armed yet.
  if (_rx_ps_armed || _nf_calib_active || (_rx_ps_enabled && !isInRecvMode())) return;

  if (_num_floor_samples >= NUM_NOISE_FLOOR_SAMPLES) {  // previous batch is complete
    startFloorBatch();
    return;
  }

  // A batch is still running. Samples are only accepted below _noise_floor + SAMPLING_THRESHOLD,
  // so if the ambient floor has risen by more than that, NOTHING is accepted: the batch never
  // completes, every later trigger is ignored as 'still sampling', and _noise_floor stays frozen
  // at its old low value for good. With int.thresh enabled that reads as a channel that is
  // permanently busy, because getCurrentRSSI() is then always above _noise_floor + threshold.
  // So the batch gets a deadline.
  if ((uint32_t)(millis() - _floor_batch_start) < NOISE_FLOOR_BATCH_TIMEOUT) return;

  if (_num_floor_samples >= MIN_NOISE_FLOOR_SAMPLES) {
    publishNoiseFloor();    // short batch, but enough samples to mean something
  } else {
    // Not even that. The stored floor may be the thing blocking acceptance, so let the next
    // batch converge unfiltered, the same way it does at boot. The published floor is kept
    // until that batch replaces it: zeroing it would switch int.thresh off in the meantime.
    MESH_DEBUG_PRINTLN("RadioLibWrapper: noise floor batch starved (%d samples), reconverging",
                       (int)_num_floor_samples);
    _floor_unfiltered = true;
  }
  startFloorBatch();
}

bool RadioLibWrapper::isNoiseFloorSampling() const {
  return _num_floor_samples < NUM_NOISE_FLOOR_SAMPLES;
}

void RadioLibWrapper::doResetAGC() {
  _radio->sleep();  // warm sleep to reset analog frontend
}

void RadioLibWrapper::resetAGC() {
  // make sure we're not mid-receive or mid-transmit of a packet
  if (isPacketPendingOrReceiving() || state == STATE_TX_WAIT) return;

  // Duty-cycled receiver (or one already out of the duty cycle for a calibration)?
  const bool duty_cycled = _rx_ps_armed || _nf_calib_active;
  if (_rx_ps_armed) stopReceiveDutyCycle();

  doResetAGC();
  state = STATE_IDLE;   // trigger a startReceive()

  if (duty_cycled) {
    // Nothing samples in the background in this mode, so the floor has to be re-measured
    // on purpose. Run the RXPS calibration now instead of blocking here: it keeps the radio
    // in continuous RX, samples from loop(), publishes only a batch of at least
    // MIN_NOISE_FLOOR_SAMPLES and then re-arms the duty cycle. Unfiltered, for the reason
    // given below; the published floor stays in place until the new one replaces it.
    _floor_unfiltered = true;
    beginNoiseFloorCalib(millis());
    return;
  }

  // Reset noise floor sampling so it reconverges from scratch.
  // Without this, a stuck _noise_floor of -120 makes the sampling threshold
  // too low (-106) to accept normal samples (~-105), self-reinforcing the
  // stuck value even after the receiver has recovered.
  _noise_floor = 0;
  startFloorBatch();
}

// Clear the RX/idle state so the next loop calls startRecv() again, without
// dropping an STATE_INT_READY that the ISR may raise while we are in here.
// A plain `state = STATE_IDLE` loses that flag (and with it, a received
// packet) when setFlag() fires between the test and the store.
void RadioLibWrapper::requestRestartRecv() {
  noInterrupts();
  if ((state & ~STATE_INT_READY) != STATE_TX_WAIT) {
    state &= STATE_INT_READY;   // STATE_IDLE, but keep a pending interrupt
  }
  interrupts();
}

bool RadioLibWrapper::isPacketPendingOrReceiving() {
  return (state & STATE_INT_READY) != 0 || isReceivingPacket();
}

void RadioLibWrapper::noiseFloorCalibCheck() {
  unsigned long now = millis();
  if (_nf_calib_active) {
    if (!_rx_ps_enabled || (long)(now - _nf_calib_deadline) >= 0) {
      endNoiseFloorCalib(now);
    } else if (_rx_ps_armed && !isPacketPendingOrReceiving()) {
      // A packet may have delayed the RXPS-to-continuous-RX transition.
      requestRestartRecv();
    }
  } else if (_rx_ps_enabled && _rx_ps_armed && state == STATE_RX &&
             (_nf_last_calib == 0 || now - _nf_last_calib >= NF_CALIB_INTERVAL_MS) &&
             !isPacketPendingOrReceiving()) {
    beginNoiseFloorCalib(now);
    if (!isPacketPendingOrReceiving()) requestRestartRecv();
  }
}

// Opens a calibration window: the next RX start is continuous (see startReceiveMode()),
// loop() samples into a fresh batch after the settle time, and endNoiseFloorCalib()
// publishes it and hands the receiver back to the duty cycle.
void RadioLibWrapper::beginNoiseFloorCalib(unsigned long now) {
  _nf_calib_active = true;
  _nf_calib_deadline = now + NF_CALIB_TIMEOUT_MS;
  _nf_sample_from = now + NF_CALIB_SETTLE_MS;
  startFloorBatch();
}

void RadioLibWrapper::endNoiseFloorCalib(unsigned long now) {
  if (_num_floor_samples >= MIN_NOISE_FLOOR_SAMPLES && _floor_sample_sum != 0) {
    publishNoiseFloor();
  } else {
    // Starved (channel busy, or the floor rose past the sampling filter). Same policy as a
    // starved background batch: keep the published floor and let the next calibration
    // sample unfiltered, rather than switch int.thresh off with a zero until then.
    _floor_unfiltered = true;
  }
  // Close the batch. Left part-filled it would be resumed by loop() - with its sum already
  // cleared - as soon as the radio went back to continuous RX (RXPS turned off, arming
  // failed, OTA session). The next trigger then starts a clean one.
  _num_floor_samples = NUM_NOISE_FLOOR_SAMPLES;
  _floor_sample_sum = 0;
  _nf_calib_active = false;
  _nf_last_calib = now;
  if (!isPacketPendingOrReceiving()) requestRestartRecv();
}

void RadioLibWrapper::loop() {
  noiseFloorCalibCheck();

  if (_num_floor_samples < NUM_NOISE_FLOOR_SAMPLES) {
    // No RSSI read while duty-cycling (the chip is mostly asleep), nor before a
    // calibration window has settled into continuous RX.
    if (state == STATE_RX && !_rx_ps_armed &&
        !(_nf_calib_active && (long)(millis() - _nf_sample_from) < 0) && !isReceivingPacket()) {
      int rssi = getCurrentRSSI();
      if (_floor_unfiltered || rssi < _noise_floor + SAMPLING_THRESHOLD) {  // only consider samples below current floor + sampling THRESHOLD
        _num_floor_samples++;
        _floor_sample_sum += rssi;
      }
    }
  } else if (_floor_sample_sum != 0) {
    if (_nf_calib_active) {
      endNoiseFloorCalib(millis());   // publishes, then hands the receiver back to the duty cycle
    } else {
      publishNoiseFloor();
    }
  }
}

void RadioLibWrapper::startRecv() {
  #if defined(USE_LR2021)
  _radio->standby(); // without this LR2021 can throw -706 when calling startReceive after hardware CAD when side detectors are enabled
  #endif
  int err = startReceiveMode();
  if (err == RADIOLIB_ERR_NONE) {
    state = STATE_RX;
    if (_nf_calib_active && !_rx_ps_armed) _nf_sample_from = millis() + NF_CALIB_SETTLE_MS;
  } else {
    MESH_DEBUG_PRINTLN("RadioLibWrapper: error: startReceive(%d)", err);
  }
}

int16_t RadioLibWrapper::startReceiveMode() {
  // Periodic calibration switches RXPS to continuous RX. Re-check at the
  // hardware transition so a preamble that arrived after the scheduler's
  // idle check is not aborted by stopReceiveDutyCycle().
  if (_nf_calib_active && _rx_ps_armed && isPacketPendingOrReceiving()) {
    return RADIOLIB_ERR_NONE;
  }
  if (_rx_ps_armed) stopReceiveDutyCycle();
  // A firmware update streams chunks back to back, often on a short-preamble
  // preset at the edge of range: duty-cycled RX only gets part of each preamble
  // and misses the weak ones. Receive continuously while a session is open;
  // the first RX restart after it closes re-arms the duty cycle.
  if (!_rx_ps_enabled || _nf_calib_active || _board->isOTASessionActive()) {
    _rx_ps_armed = false;
    _rx_ps_last_error = RADIOLIB_ERR_NONE;
    return _radio->startReceive();
  }

  if (!_rx_ps_arm_retry.canAttempt()) {
    // arming has failed repeatedly; stop paying for a doomed SPI round-trip on
    // every RX restart. A config change (setRxPowerSaving) re-enables retries.
    _rx_ps_armed = false;
    return _radio->startReceive();
  }

  const RadioLibIrqFlags_t irq_flags =
      RADIOLIB_IRQ_RX_DEFAULT_FLAGS |
      (1UL << RADIOLIB_IRQ_PREAMBLE_DETECTED);
  const RadioLibIrqFlags_t irq_mask =
      (1UL << RADIOLIB_IRQ_RX_DONE) |
      (1UL << RADIOLIB_IRQ_TIMEOUT) |
      (1UL << RADIOLIB_IRQ_CRC_ERR) |
      (1UL << RADIOLIB_IRQ_HEADER_ERR);

  uint32_t eff_rx_us = _rx_ps_rx_us;
  uint32_t eff_sleep_us = _rx_ps_sleep_us;
  int16_t err = armDutyCycle(irq_flags, irq_mask, &eff_rx_us, &eff_sleep_us);
  if (err == RADIOLIB_ERR_NONE) {
    _rx_ps_armed = true;
    _rx_ps_last_error = RADIOLIB_ERR_NONE;
    _rx_ps_arm_retry.recordSuccess();
    _rx_ps_eff_rx_us = eff_rx_us;
    _rx_ps_eff_sleep_us = eff_sleep_us;
    return err;
  }

  _rx_ps_armed = false;
  _rx_ps_last_error = err;
  _rx_ps_eff_rx_us = 0;
  _rx_ps_eff_sleep_us = 0;
  n_rx_ps_arm_failures++;
  _rx_ps_arm_retry.recordFailure();
  MESH_DEBUG_PRINTLN("RadioLibWrapper: startReceiveDutyCycle(%d), continuous RX fallback", err);
  int16_t fallback_err = _radio->startReceive();
  if (fallback_err != RADIOLIB_ERR_NONE) _rx_ps_last_error = fallback_err;
  return fallback_err;
}

void RadioLibWrapper::stopReceiveDutyCycle() {
  int16_t err = stopDutyCycleHardware();
  _rx_ps_armed = false;
  _rx_ps_eff_rx_us = 0;
  _rx_ps_eff_sleep_us = 0;
  if (err != RADIOLIB_ERR_NONE) _rx_ps_last_error = err;
}

bool RadioLibWrapper::isPacketReady() {
  if (!_rx_ps_armed) return true;
  return _radio->checkIrq(RADIOLIB_IRQ_RX_DONE) != 0;
}

void RadioLibWrapper::prepareForRadioConfig() {
  if (!_rx_ps_armed) return;

  stopReceiveDutyCycle();
  requestRestartRecv();
}

bool RadioLibWrapper::setRxPowerSaving(bool enabled, uint32_t rx_us, uint32_t sleep_us) {
  if (!applyRxPowerSaving(enabled, rx_us, sleep_us)) return false;
  _rx_ps_explicit = true;   // the application owns the setting now: the build default stands down
  _rx_ps_has_config = false;   // raw periods: whoever set them follows the radio params itself
  return true;
}

bool RadioLibWrapper::setRxPowerSavingConfig(const RxPowerSavingConfig& config) {
  if (config.enabled && !supportsRxPowerSaving()) return false;
  _rx_ps_config = config;
  _rx_ps_has_config = true;
  _rx_ps_explicit = true;
  return refitRxPowerSavingConfig();
}

// Fits the kept configuration to the SF/BW the radio runs and puts it in force. The kept
// copy is not altered, so a level that does not fit one SF/BW is back at the next that does.
bool RadioLibWrapper::refitRxPowerSavingConfig() {
  if (_rx_ps_sf == 0) return true;   // before the first setParams(): it will come through here again
  RxPowerSavingConfig fitted = _rx_ps_config;
  normalizeRxPowerSavingConfig(&fitted, _rx_ps_sf, _rx_ps_bw, rxPowerSavingCaptureCostSymbols(),
                               rxPowerSavingTransitionUs());
  return applyRxPowerSaving(fitted.enabled != 0, fitted.rx_us, fitted.sleep_us);
}

bool RadioLibWrapper::getRxPowerSavingRadioParams(uint8_t* sf, float* bw) const {
  if (_rx_ps_sf == 0) return false;
  *sf = _rx_ps_sf;
  *bw = _rx_ps_bw;
  return true;
}

bool RadioLibWrapper::applyRxPowerSaving(bool enabled, uint32_t rx_us, uint32_t sleep_us) {
  if (!isValidRxPowerSavingPeriod(rx_us) || !isValidRxPowerSavingPeriod(sleep_us)) return false;
  if (enabled && !supportsRxPowerSaving()) return false;

  _rx_ps_enabled = enabled;
  _rx_ps_rx_us = rx_us;
  _rx_ps_sleep_us = sleep_us;
  _rx_ps_last_error = RADIOLIB_ERR_NONE;
  _rx_ps_arm_retry.reset();   // new config, give the hardware a fresh chance
  requestRestartRecv();
  return true;
}

RxPowerSavingStatus RadioLibWrapper::getRxPowerSavingStatus() const {
  RxPowerSavingStatus status;
  status.supported = supportsRxPowerSaving();
  status.armed = _rx_ps_armed;
  status.last_error = _rx_ps_last_error;
  status.arm_failures = n_rx_ps_arm_failures;
  status.effective_rx_us = _rx_ps_eff_rx_us;
  status.effective_sleep_us = _rx_ps_eff_sleep_us;
  return status;
}

bool RadioLibWrapper::isInRecvMode() const {
  return (state & ~STATE_INT_READY) == STATE_RX;
}

int RadioLibWrapper::recvRaw(uint8_t* bytes, int sz) {
  int len = 0;
  if (state & STATE_INT_READY) {
    if (isPacketReady()) {
      if (_rx_ps_armed) stopReceiveDutyCycle();
      len = _radio->getPacketLength();
      if (len > 0) {
        if (len > sz) { len = sz; }
        _last_snr = _radio->getSNR();
        _last_rssi = _radio->getRSSI();
        _last_metrics_valid = true;
        int err = _radio->readData(bytes, len);
        if (err == RADIOLIB_ERR_NONE && !lastRxHadCRC()) {
          err = RADIOLIB_ERR_LORA_HEADER_DAMAGED;  // header says no CRC, so the payload was never checked
        }
        if (err != RADIOLIB_ERR_NONE) {
          MESH_DEBUG_PRINTLN("RadioLibWrapper: error: readData(%d)", err);
          len = 0;
          n_recv_errors++;
        } else {
        //  Serial.print("  readData() -> "); Serial.println(len);
          n_recv++;
        }
      }
    }
    #if defined(USE_LR2021)
    state = STATE_RX;     // LR2021 stays in Rx after readData, calling startReceive while still in Rx throws -706 errors
    #else
    state = STATE_IDLE;   // need another startReceive()
    #endif
  }

  if (state != STATE_RX) {
    startRecv();
  }
  return len;
}

uint32_t RadioLibWrapper::getEstAirtimeFor(int len_bytes) {
  return _radio->getTimeOnAir(len_bytes) / 1000;
}

bool RadioLibWrapper::startSendRaw(const uint8_t* bytes, int len) {
  if (_rx_ps_armed) stopReceiveDutyCycle();
  _board->onBeforeTransmit();
  int err = _radio->startTransmit((uint8_t *) bytes, len);
  if (err == RADIOLIB_ERR_NONE) {
    state = STATE_TX_WAIT;
    return true;
  }
  MESH_DEBUG_PRINTLN("RadioLibWrapper: error: startTransmit(%d)", err);
  idle();   // trigger another startRecv()
  _board->onAfterTransmit();
  return false;
}

bool RadioLibWrapper::isSendComplete() {
  if (state & STATE_INT_READY) {
    state = STATE_IDLE;
    n_sent++;
    return true;
  }
  return false;
}

void RadioLibWrapper::onSendFinished() {
  _radio->finishTransmit();
  _board->onAfterTransmit();
  state = STATE_IDLE;
}

int16_t RadioLibWrapper::performChannelScan() {
  return _radio->scanChannel();
}

bool RadioLibWrapper::isChannelActive() {
  // int.thresh: RSSI-based interference detection (relative to noise floor).
  //
  // Two reads, both required to be over the threshold. A single instantaneous RSSI sample has
  // several dB of spread, and one high outlier is enough to stall a transmit for a whole retry
  // period. A real carrier lasts hundreds of milliseconds, so it comfortably survives both
  // reads; the second read only happens when the first was already over, so a free channel
  // still costs exactly one SPI transaction.
  //
  // While duty-cycling, BUSY marks the chip's sleep phase: an SPI read there would wake it and
  // break the cycle, so each read is skipped then and the channel taken as free.
  if (_threshold != 0) {
    float limit = (float)(_noise_floor + _threshold);
    if (!(_rx_ps_armed && isChipBusy()) && getCurrentRSSI() > limit &&
        !(_rx_ps_armed && isChipBusy()) && getCurrentRSSI() > limit) return true;
  }

  // cad: hardware channel activity detection
  if (_cad_enabled) {
    if (_rx_ps_armed) stopReceiveDutyCycle();
    int16_t result = performChannelScan();
    // scanChannel() triggers DIO interrupt (CAD done) which sets STATE_INT_READY
    // via setFlag() ISR. Clear it before restarting RX so recvRaw() doesn't
    // try to read a non-existent packet and count a spurious recv error.
    state = STATE_IDLE;
    startRecv();
    if (result != RADIOLIB_CHANNEL_FREE) return true;
  }

  return false;
}

float RadioLibWrapper::getLastRSSI() const {
  if (_last_metrics_valid) return _last_rssi;
  return _rx_ps_armed ? 0 : _radio->getRSSI();
}
float RadioLibWrapper::getLastSNR() const {
  if (_last_metrics_valid) return _last_snr;
  return _rx_ps_armed ? 0 : _radio->getSNR();
}

// Approximate SNR threshold per SF for successful reception (based on Semtech datasheets)
static float snr_threshold[] = {
    -7.5,  // SF7 needs at least -7.5 dB SNR
    -10,   // SF8 needs at least -10 dB SNR
    -12.5, // SF9 needs at least -12.5 dB SNR
    -15,  // SF10 needs at least -15 dB SNR
    -17.5,// SF11 needs at least -17.5 dB SNR
    -20   // SF12 needs at least -20 dB SNR
};

float RadioLibWrapper::packetScoreInt(float snr, int sf, int packet_len) {
  if (sf < 7) return 0.0f;

  if (snr < snr_threshold[sf - 7]) return 0.0f;    // Below threshold, no chance of success

  auto success_rate_based_on_snr = (snr - snr_threshold[sf - 7]) / 10.0;
  auto collision_penalty = 1 - (packet_len / 256.0);   // Assuming max packet of 256 bytes

  return max(0.0, min(1.0, success_rate_based_on_snr * collision_penalty));
}

PacketMillis RadioLibWrapper::calcMaxPacketMillis(uint8_t sf, float bw, uint8_t cr, uint8_t preambleSymbols) {
  // based on RadioLib's calculateTimeOnAir()
  uint32_t tsym_us = ((uint32_t)10000 << sf) / (bw * 10);
  uint32_t sfCoeff1_x4 = (sf == 5 || sf == 6) ? 25 : 17; // 6.25 : 4.25, semtech magic numbers to account for sync word + sfd

  // preamble + syncword + sfd + header
  uint32_t preamble_us = (((preambleSymbols + 8) * 4 + sfCoeff1_x4) * tsym_us) / 4;

  // airtime for max packet at current radio settings
  uint32_t total_us   = _radio->getTimeOnAir(MAX_TRANS_UNIT);
  // airtime for payload only (no preamble, header or SOF)
  uint32_t payload_us = total_us > preamble_us ? total_us - preamble_us : 4000 - preamble_us; // fallback to 4 secs at worst case
  // rescale payload_us for max possible CR
  if (cr >= 5 && cr < 8) { payload_us = (payload_us * 8) / cr; }

  PacketMillis pm {(preamble_us + 999) / 1000, (payload_us + 999) / 1000};

  // Cached for the dispatcher's transmit deadlines. Those have to be derived from the same
  // airtime figures the radio uses to time out its own stuck Rx IRQ flags, otherwise the two
  // disagree and a legitimately long reception gets cut short by a forced transmit.
  _preamble_millis = pm.preambleMillis;
  _max_packet_millis = pm.preambleMillis + pm.payloadMillis;

  return pm;
}

// Returns true when the radio still needs the main loop (so the core must NOT idle yet),
// false when it is parked in RX and the next DIO1 edge will wake it.
bool RadioLibWrapper::prepareForSleep() {
  if ((state & ~STATE_INT_READY) == STATE_TX_WAIT) return true;   // transmitting: restarting RX here would cut the packet
  if (state & STATE_INT_READY) return true;
  // Make sure the radio is actually in RX before the core idles, otherwise there
  // would be no DIO1 edge to wake it.
  if ((state & ~STATE_INT_READY) != STATE_RX) startRecv();
  // A noise floor calibration is sampled from the main loop, so it keeps the core awake too.
  return (state & STATE_INT_READY) != 0 || state != STATE_RX || _nf_calib_active;
}

// Called by the duty-cycle capable wrappers from setParams(), once the new SF/BW are set.
// A configuration kept for the application is fitted to them again. Otherwise the build
// default, for firmware that never configures RXPS itself, is: it only holds until the
// application calls setRxPowerSaving(), after which the setting is the application's
// (a user choice, `off` included) and setParams() must not undo it.
void RadioLibWrapper::applyDefaultRxPowerSaving(uint8_t sf, float bw) {
  _rx_ps_sf = sf;
  _rx_ps_bw = bw;
  if (_rx_ps_has_config) {
    refitRxPowerSavingConfig();
    return;
  }
#if RX_POWERSAVING_BUILD_DEFAULT
  if (_rx_ps_explicit) return;
  uint32_t rx_us, sleep_us;
  if (supportsRxPowerSaving() && calcRxPowerSavingLevel(
      RX_POWERSAVING_BALANCED_LEVEL, sf, bw, RX_POWERSAVING_PROFILE_PREAMBLE,
      &rx_us, &sleep_us, rxPowerSavingCaptureCostSymbols(), rxPowerSavingTransitionUs())) {
    applyRxPowerSaving(true, rx_us, sleep_us);
  } else {
    applyRxPowerSaving(false, RX_POWERSAVING_DEFAULT_RX_US, RX_POWERSAVING_DEFAULT_SLEEP_US);
  }
#else
  (void)sf; (void)bw;
#endif
}
