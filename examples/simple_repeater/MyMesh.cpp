#include "MyMesh.h"
#include <algorithm>
#include <helpers/sensors/LPPDataHelpers.h>
#include <helpers/UTF8Helpers.h>

// Optional board hooks: platforms that can detach USB to save power provide these.
// Weak no-ops elsewhere, so 'usb on/off/status' answers "unsupported".
extern "C" bool meshcore_board_usb_supported(void) __attribute__((weak));
extern "C" bool meshcore_board_usb_supported(void) {
  return false;
}
extern "C" bool meshcore_board_usb_on_demand(void) __attribute__((weak));
extern "C" bool meshcore_board_usb_on_demand(void) {
  return false;
}
extern "C" bool meshcore_board_usb_off_demand(void) __attribute__((weak));
extern "C" bool meshcore_board_usb_off_demand(void) {
  return false;
}
extern "C" bool meshcore_board_usb_is_connected(void) __attribute__((weak));
extern "C" bool meshcore_board_usb_is_connected(void) {
  return false;
}

/* ------------------------------ Config -------------------------------- */

#ifndef LORA_FREQ
  #define LORA_FREQ 915.0
#endif
#ifndef LORA_BW
  #define LORA_BW 250
#endif
#ifndef LORA_SF
  #define LORA_SF 10
#endif
#ifndef LORA_CR
  #define LORA_CR 5
#endif
#ifndef LORA_TX_POWER
  #define LORA_TX_POWER 20
#endif

#ifndef ADVERT_NAME
  #define ADVERT_NAME "repeater"
#endif
#ifndef ADVERT_LAT
  #define ADVERT_LAT 0.0
#endif
#ifndef ADVERT_LON
  #define ADVERT_LON 0.0
#endif

#ifndef ADMIN_PASSWORD
  #define ADMIN_PASSWORD "password"
#endif

#ifndef SERVER_RESPONSE_DELAY
  #define SERVER_RESPONSE_DELAY 300
#endif

#ifndef TXT_ACK_DELAY
  #define TXT_ACK_DELAY 200
#endif

#ifndef SENSOR_READ_INTERVAL_SECS
  #define SENSOR_READ_INTERVAL_SECS  60
#endif

#ifndef TELEM_SUBSCRIBE_MAX_SECS
  #define TELEM_SUBSCRIBE_MAX_SECS  3600
#endif

#define FIRMWARE_VER_LEVEL       2

#define REQ_TYPE_GET_STATUS         0x01 // same as _GET_STATS
#define REQ_TYPE_KEEP_ALIVE         0x02
#define REQ_TYPE_GET_TELEMETRY_DATA 0x03
#define REQ_TYPE_GET_ACCESS_LIST    0x05
#define REQ_TYPE_GET_NEIGHBOURS     0x06
#define REQ_TYPE_GET_OWNER_INFO     0x07     // FIRMWARE_VER_LEVEL >= 2
#define REQ_TYPE_OTA_BINARY         0x70

#define REQ_TYPE_SUBSCRIBE           0x08
#define REQ_TYPE_UNSUBSCRIBE         0x09

#define RESP_SERVER_LOGIN_OK        0 // response to ANON_REQ

#define ANON_REQ_TYPE_REGIONS      0x01
#define ANON_REQ_TYPE_OWNER        0x02
#define ANON_REQ_TYPE_BASIC        0x03   // just remote clock

#define CLI_REPLY_DELAY_MILLIS      600

/* ------------------------- Mesh OTA timing ---------------------------- */
// An OTA transfer is a long chain of small request/reply round trips, and each
// of the standard delays below is tuned for sparse human traffic. Applied to a
// firmware upload they dominate the transfer time: the 300ms response delay
// alone adds ~15s. While an OTA session is running the client sits silent in
// RX, so a short turnaround is safe.
#ifndef OTA_CLI_REPLY_DELAY_MILLIS
  #define OTA_CLI_REPLY_DELAY_MILLIS 40
#endif
#ifndef OTA_TXT_ACK_DELAY
  #define OTA_TXT_ACK_DELAY 0
#endif
// See MyMesh::loop(): how long a 'tempradio ...,ota' preset outlives the last
// open update session (or the switch, if none ever opened).
#ifndef TEMP_RADIO_OTA_IDLE_MILLIS
  #define TEMP_RADIO_OTA_IDLE_MILLIS (2UL * 60UL * 1000UL)
#endif

#ifndef OTA_SERVER_RESPONSE_DELAY_MILLIS
  #define OTA_SERVER_RESPONSE_DELAY_MILLIS 40
#endif

#define LAZY_CONTACTS_WRITE_DELAY    5000
#define PING_TIMEOUT_MILLIS          8000
#define PING_MAX_COUNT               100   // max pings accepted by a single 'ping' command
#define PING_INTERVAL_MILLIS         1700   // pacing gap between consecutive pings (>= CLI_REPLY_DELAY_MILLIS so remote replies keep their order)

// Route discovery ('trace') reuses the standard encrypted anonymous-login -> PATH exchange.
// Intermediate relays and the target need no trace-specific firmware; three unique floods
// can sample different propagation trees.
#define TRACE_PROBE_INTERVAL_MILLIS       8000   // between probes, counted from the actual transmission
#define TRACE_REPLY_TIMEOUT_MILLIS       60000   // collection window after each transmitted probe
#define TRACE_SESSION_MAX_MILLIS         90000   // hard limit on the whole probe phase
#define TRACE_REMOTE_START_DELAY_MILLIS   1500   // lets the immediate CLI reply leave before the first probe
#define TRACE_LINE_DELAY_MILLIS           1000   // pacing of remote report lines (>= CLI_REPLY_DELAY_MILLIS keeps their order)
#define TRACE_REPORT_MAX_MILLIS          60000
#define TRACE_REPORT_RETRY_MILLIS          500
#define TRACE_LOGIN_DATA_LEN                 9

/* --------------------- Conditional flood retry ------------------------ */

#ifndef ENABLE_FLOOD_CONDITIONAL_RETRY
  #define ENABLE_FLOOD_CONDITIONAL_RETRY 1
#endif
#ifndef FLOOD_RETRY_MAX_RETRANSMITS
  #define FLOOD_RETRY_MAX_RETRANSMITS 3
#endif
#ifndef FLOOD_RETRY_CONFIRM_WINDOW_MS
  #define FLOOD_RETRY_CONFIRM_WINDOW_MS 2500
#endif
#ifndef FLOOD_RETRY_GAP_MIN_MS
  #define FLOOD_RETRY_GAP_MIN_MS 350
#endif
#ifndef FLOOD_RETRY_GAP_MAX_MS
  #define FLOOD_RETRY_GAP_MAX_MS 1200
#endif
#ifndef FLOOD_RETRY_AIRTIME_FACTOR
  #define FLOOD_RETRY_AIRTIME_FACTOR 8
#endif
// How long a tracked flood may sit in the TX queue (duty cycle, busy channel)
// before the slot is given up. The confirm window only starts once it is sent.
#ifndef FLOOD_RETRY_QUEUE_TIMEOUT_MS
  #define FLOOD_RETRY_QUEUE_TIMEOUT_MS 30000
#endif
// After this many floods in a row that nobody was heard relaying, assume there
// is no repeater downstream (edge of the mesh) and stop retransmitting. Floods
// are still tracked, so the first relay heard switches retries back on.
#ifndef FLOOD_RETRY_LEAF_STREAK
  #define FLOOD_RETRY_LEAF_STREAK 4
#endif

#define OTHER_PREFS_VERSION  1
#define OTHER_PREFS_FILE     "/other_prefs"

static const char* skipCommandSpaces(const char* p) {
  while (*p == ' ') p++;
  return p;
}

// Binary transport opcodes MyMesh needs to tell apart (payload[1] of a
// REQ_TYPE_OTA_BINARY request). The full set lives in the board controllers.
#define OTA_BIN_OP_START   1
#define OTA_BIN_OP_WRITE   3
#define OTA_BIN_OP_END     4
#define OTA_BIN_OP_STATUS  5

// New reply, safe for older clients: they treat anything starting with "Err" as
// a failure.
#define OTA_BUSY_REPLY  "Err - OTA busy"

enum OtaCliKind : uint8_t {
  OTA_CLI_NONE = 0,   // not an OTA command
  OTA_CLI_START,      // 'start ota'
  OTA_CLI_STATUS,     // 'ota status': read-only
  OTA_CLI_END,        // 'ota end'
  OTA_CLI_OTHER       // any other 'ota ...'
};

static bool isCliWord(const char* p, const char* word) {
  size_t n = strlen(word);
  return strncmp(p, word, n) == 0 && (p[n] == 0 || p[n] == ' ');
}

// The one place that decides what an OTA CLI command is: exactly 'start ota' and
// 'ota [<sub-command> ...]', the same two CommonCLI::handleCommand() executes.
// Accepts the raw text as received (leading spaces, optional '<hex>|' prefix) or
// the already stripped command: the prefix is measured by the same rule
// handleCommand() strips it with, never assumed to be a fixed width.
static OtaCliKind classifyOtaCommand(const char* command) {
  if (command == NULL) return OTA_CLI_NONE;
  const char* p = skipCommandSpaces(command);
  p += CommonCLI::getCommandPrefixLen(p);

  // strncmp, not memcmp: the text can be shorter than the word compared against.
  if (isCliWord(p, "start ota")) return OTA_CLI_START;
  if (!isCliWord(p, "ota")) return OTA_CLI_NONE;   // 'otaxyz' is not ours

  p = skipCommandSpaces(p + 3);
  if (isCliWord(p, "status")) return OTA_CLI_STATUS;
  if (isCliWord(p, "end")) return OTA_CLI_END;
  return OTA_CLI_OTHER;
}

// A temporary preset moves the node off the shared mesh channel, where the only
// other station is the OTA client, silent while it waits for a reply. On the
// normal preset the mesh keeps its standard channel-access behaviour, even
// during an update.
bool MyMesh::otaOwnsChannel() const {
  return tempRadioApplied() && board.isOTASessionActive();
}

void MyMesh::noteOtaTraffic() {
  if (temp_radio_ota_quiet_since) temp_radio_ota_quiet_since = millis() | 1;

  // A transfer can outlast the 'tempradio' timeout it was started with; reverting
  // the radio in the middle of it strands both ends. While a session is being fed,
  // keep the preset for at least the idle window past this packet - never longer,
  // so a client that goes away still gets the node back on its normal channel.
  if (tempRadioApplied() && board.isOTASessionActive()) {
    unsigned long keep_until = _ms->getMillis() + TEMP_RADIO_OTA_IDLE_MILLIS;
    if ((long)(keep_until - revert_radio_at) > 0) {
      revert_radio_at = keep_until ? keep_until : 1;   // 0 means 'no revert pending'
    }
  }
}

// True when 'client' must be kept out of the running OTA session: someone else
// opened it. A session opened from the serial console has no owner and is not
// guarded (as before); the console itself (client == NULL) is never refused.
bool MyMesh::isOtaBusyFor(const ClientInfo* client) const {
  if (client == NULL || !ota_owner_known || !board.isOTASessionActive()) return false;
  return memcmp(ota_owner_key, client->id.pub_key, PUB_KEY_SIZE) != 0;
}

// 'client' opened a session with the command stamped 'start_timestamp'
// (NULL: the serial console, a session without an owner).
void MyMesh::noteOtaSessionOpened(const ClientInfo* client, uint32_t start_timestamp) {
  ota_owner_known = (client != NULL);
  if (client == NULL) return;
  memcpy(ota_owner_key, client->id.pub_key, PUB_KEY_SIZE);

  // Every update ends in a reboot, which forgets the in-RAM anti-replay
  // timestamps: a recorded session could then be played back to put an older
  // image in. Persisting the timestamp of this START makes it, and the login
  // before it, a replay for good - see ClientACL::saveReplayFloor() for why the
  // START and not a later packet. One flash write per session, done now so a
  // power cut mid-transfer is covered too.
  // Not covered, as upstream: packets recorded AFTER this START stay replayable
  // after a reboot. For an update they are useless without a START (BEGIN is
  // refused); a lone replayed 'reboot' or 'tempradio' is a denial of service at
  // most. Closing that would need a floor at the end of the transfer, and with
  // it the lock-out described in ClientACL.cpp.
  acl.saveReplayFloor(_fs, client, start_timestamp);
}

int MyMesh::getAGCResetInterval() const {
  // The periodic AGC reset puts the radio into a brief warm sleep; during an
  // OTA chunk stream that RX gap loses packets (seen as periodic resync
  // bursts), so suspend it while a session is active.
  if (board.isOTASessionActive()) {
    return 0;
  }
  return ((int)_prefs.agc_reset_interval) * 4000;   // milliseconds
}

uint32_t MyMesh::getCADFailRetryDelay() const {
  // At the fast OTA presets (low SF) the sticky PREAMBLE_DETECTED flag is
  // frequently raised by noise; the default 120-360ms backoff quantizes every
  // STATUS reply stall to multiples of that and dominates checkpoint latency.
  // During an OTA session on a temporary preset the channel is otherwise quiet,
  // so re-check quickly. Not on the normal preset: there the busy channel is
  // real mesh traffic (see otaOwnsChannel()).
  if (otaOwnsChannel()) {
    return 20;
  }
  return mesh::Mesh::getCADFailRetryDelay();
}

uint32_t MyMesh::getCADFailMaxDuration() const {
  // Bound how long a noise-stuck preamble flag can defer the STATUS reply;
  // the OTA client is silent while waiting, so forcing TX after 400ms is safe -
  // on a temporary preset only. On the shared channel a forced transmit would
  // land on top of someone else's packet.
  if (otaOwnsChannel()) {
    return 400;
  }
  return mesh::Mesh::getCADFailMaxDuration();
}

void MyMesh::putNeighbour(const mesh::Identity &id, uint32_t timestamp, float snr) {
#if MAX_NEIGHBOURS // check if neighbours enabled
  // find existing neighbour, else use least recently updated
  uint32_t oldest_timestamp = 0xFFFFFFFF;
  NeighbourInfo *neighbour = &neighbours[0];
  for (int i = 0; i < MAX_NEIGHBOURS; i++) {
    // if neighbour already known, we should update it
    if (id.matches(neighbours[i].id)) {
      neighbour = &neighbours[i];
      break;
    }

    // otherwise we should update the least recently updated neighbour
    if (neighbours[i].heard_timestamp < oldest_timestamp) {
      neighbour = &neighbours[i];
      oldest_timestamp = neighbour->heard_timestamp;
    }
  }

  // update neighbour info
  neighbour->id = id;
  neighbour->advert_timestamp = timestamp;
  neighbour->heard_timestamp = getRTCClock()->getCurrentTime();
  neighbour->snr = (int8_t)(snr * 4);
#endif
}

// Nearest scheduled wake for a low-power idle: the deadline of an in-progress ping or
// trace session, and the earliest deadline among the active flood-retry slots.
// Returns 0 when nothing is pending.
uint32_t MyMesh::nextAppWake(uint32_t now) const {
  uint32_t best = 0;

  if (pending_ping.session_active && (pending_ping.active || pending_ping.next_pending)) {
    best = pending_ping.active ? pending_ping.expiry_at : pending_ping.next_at;
    if (best == 0) best = 1;   // 0 is this hook's "nothing pending", and a deadline can land on it
  }
  if (pending_trace.session_active) {
    uint32_t t = now;   // nothing scheduled (a probe waits in the TX queue, a local report is due): right away
    if (pending_trace.phase == TRACE_PHASE_PROBE) {
      t = pending_trace.hard_deadline;
      if (!pending_trace.tx_pending) {
        uint32_t work = now;
        if (pending_trace.next_probe < TRACE_DISCOVERY_PROBES) {
          work = pending_trace.next_probe_at;
        } else if (pending_trace.has_deadline) {
          work = pending_trace.deadline;
        }
        if ((int32_t)(work - t) < 0) t = work;
      }
    } else if (pending_trace.owner.reply_remote) {
      t = pending_trace.next_report_at;
      if ((int32_t)(pending_trace.report_deadline - t) < 0) t = pending_trace.report_deadline;
    }
    if (t == 0) t = 1;
    if (best == 0 || (int32_t)(t - best) < 0) best = t;
  }
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  for (int i = 0; i < (int)(sizeof(_flood_retry) / sizeof(_flood_retry[0])); i++) {
    if (!_flood_retry[i].active) continue;
    uint32_t t = _flood_retry[i].next_retry_at;
    if (t == 0) t = 1;   // 0 means "nothing pending" to the caller
    if (best == 0 || (int32_t)(t - best) < 0) best = t;
  }
#endif

  return best;
}

// Resolves a full pubkey, or a unique prefix matched against the neighbours table.
// 'trace' (for_trace) reaches beyond the neighbours: its prefix is also matched against
// the ACL, must be at least TRACE_MIN_PREFIX_SIZE bytes, and its hex is validated.
bool MyMesh::resolveNodeTarget(const char* destination, mesh::Identity& target, char* error_reply, bool for_trace) {
  while (*destination == ' ') {
    destination++;
  }
  if (*destination == 0) {
    strcpy(error_reply, "Err - destination required");
    return false;
  }

  int hex_len = strlen(destination);
  if ((hex_len & 1) != 0) {
    strcpy(error_reply, "Err - hex length must be even");
    return false;
  }
  if (for_trace) {   // Utils::fromHex() takes any character
    for (const char* p = destination; *p; p++) {
      if (!isxdigit((unsigned char)*p)) {
        strcpy(error_reply, "Err - bad pubkey/prefix (hex only)");
        return false;
      }
    }
  }

  if (hex_len == PUB_KEY_SIZE * 2) {
    if (!mesh::Utils::fromHex(target.pub_key, PUB_KEY_SIZE, destination)) {
      strcpy(error_reply, "Err - bad pubkey");
      return false;
    }
  } else {
    int prefix_len = hex_len / 2;
    if (prefix_len <= 0 || prefix_len > PUB_KEY_SIZE) {
      strcpy(error_reply, "Err - bad pubkey prefix");
      return false;
    }
    if (for_trace && prefix_len < TRACE_MIN_PREFIX_SIZE) {
      strcpy(error_reply, "Err - prefix too short (4 hex chars min)");
      return false;
    }

    uint8_t prefix[PUB_KEY_SIZE];
    if (!mesh::Utils::fromHex(prefix, prefix_len, destination)) {
      strcpy(error_reply, "Err - bad pubkey prefix");
      return false;
    }

    int matches = 0;
#if MAX_NEIGHBOURS
    for (int i = 0; i < MAX_NEIGHBOURS; i++) {
      if (neighbours[i].heard_timestamp == 0) {
        continue;
      }
      if (memcmp(neighbours[i].id.pub_key, prefix, prefix_len) == 0) {
        target = neighbours[i].id;
        matches++;
      }
    }
#endif
    if (for_trace) {
      for (int i = 0; i < acl.getNumClients(); i++) {
        const mesh::Identity& id = acl.getClientByIdx(i)->id;
        if (memcmp(id.pub_key, prefix, prefix_len) != 0) continue;
        if (matches > 0 && id.matches(target)) continue;   // the neighbour already counted
        target = id;
        matches++;
      }
    }
    if (matches == 0) {
      strcpy(error_reply, for_trace ? "Err - unknown prefix (not a neighbor nor in ACL): use the full pubkey"
                                    : "Err - neighbor not found");
      return false;
    }
    if (matches > 1) {
      strcpy(error_reply, "Err - ambiguous prefix");
      return false;
    }
  }

  if (target.matches(self_id)) {
    strcpy(error_reply, for_trace ? "Err - cannot trace self" : "Err - cannot ping self");
    return false;
  }
  return true;
}

// Remembers who is running the CLI command being handled, for its asynchronous replies.
void MyMesh::captureCliOwner(AsyncCliOwner& owner, bool reply_remote, const char* cli_prefix) {
  owner.reply_remote = reply_remote;
  owner.local_out = _local_reply_sink;
  owner.requester = active_cli_client ? active_cli_client->id : self_id;
  owner.requester_path_hash_size = active_cli_path_hash_size > 0 ? active_cli_path_hash_size : PATH_HASH_SIZE;
  // Region of the request, kept by id for the async replies: recv_pkt_region is per-packet state
  owner.req_has_region = reply_remote && recv_pkt_region != NULL;
  owner.req_region_id = owner.req_has_region ? recv_pkt_region->id : 0;
  StrHelper::strncpy(owner.cli_prefix, cli_prefix ? cli_prefix : "", sizeof(owner.cli_prefix));
}

bool MyMesh::startPingSession(const mesh::Identity& target, uint16_t count, bool reply_remote,
                              const char* cli_prefix, char* error_reply) {
  if (pending_ping.session_active) {
    strcpy(error_reply, "Err - ping busy");
    return false;
  }
  if (pending_trace.session_active) {   // one long-running session at a time
    strcpy(error_reply, "Err - trace in progress ('trace stop' to cancel)");
    return false;
  }

  pending_ping.session_active = true;
  captureCliOwner(pending_ping.owner, reply_remote, cli_prefix);
  pending_ping.target = target;
  pending_ping.count = count;
  pending_ping.seq = 0;
  pending_ping.recv = 0;
  pending_ping.next_pending = false;
  pending_ping.rtt_sum = pending_ping.rtt_min = pending_ping.rtt_max = 0;
  pending_ping.lsnr_sum = 0; pending_ping.lsnr_min = pending_ping.lsnr_max = 0;
  pending_ping.rsnr_sum = 0; pending_ping.rsnr_min = pending_ping.rsnr_max = 0;
  pending_ping.active = false;

  if (!firePing(error_reply)) {
    pending_ping.session_active = false;
    return false;
  }
  return true;
}

// Sends one TRACE for the next sequence number and arms the in-flight state.
bool MyMesh::firePing(char* error_reply) {
  uint8_t path[4];
  memcpy(path, pending_ping.target.pub_key, sizeof(path));
  uint8_t flags = 0x02; // 4-byte trace path hashes, same encoding as companion TRACE
  uint32_t auth_code;
  getRNG()->random((uint8_t*)&pending_ping.tag, 4);
  getRNG()->random((uint8_t*)&auth_code, 4);

  mesh::Packet* pkt = createTrace(pending_ping.tag, auth_code, flags);
  if (pkt == NULL) {
    if (error_reply) strcpy(error_reply, "Err - packet pool empty");
    return false;
  }

  pending_ping.seq++;
  pending_ping.active = true;
  pending_ping.success = false;
  pending_ping.started_at = millis();
  pending_ping.expiry_at = futureMillis(PING_TIMEOUT_MILLIS);
  pending_ping.next_pending = false;
  pending_ping.remote_snr = 0;
  pending_ping.local_snr = 0;

  sendDirect(pkt, path, sizeof(path));
  return true;
}

// Folds the just-completed in-flight ping into the session aggregates.
void MyMesh::accumulatePingStats() {
  if (!pending_ping.success) return;  // misses don't contribute to rtt/snr stats

  unsigned long rtt = pending_ping.last_rtt;
  if (pending_ping.recv == 0) {  // first sample seeds the min/max trackers
    pending_ping.rtt_min = pending_ping.rtt_max = rtt;
    pending_ping.lsnr_min = pending_ping.lsnr_max = pending_ping.local_snr;
    pending_ping.rsnr_min = pending_ping.rsnr_max = pending_ping.remote_snr;
  } else {
    if (rtt < pending_ping.rtt_min) pending_ping.rtt_min = rtt;
    if (rtt > pending_ping.rtt_max) pending_ping.rtt_max = rtt;
    if (pending_ping.local_snr < pending_ping.lsnr_min) pending_ping.lsnr_min = pending_ping.local_snr;
    if (pending_ping.local_snr > pending_ping.lsnr_max) pending_ping.lsnr_max = pending_ping.local_snr;
    if (pending_ping.remote_snr < pending_ping.rsnr_min) pending_ping.rsnr_min = pending_ping.remote_snr;
    if (pending_ping.remote_snr > pending_ping.rsnr_max) pending_ping.rsnr_max = pending_ping.remote_snr;
  }
  pending_ping.recv++;
  pending_ping.rtt_sum += rtt;
  pending_ping.lsnr_sum += pending_ping.local_snr;
  pending_ping.rsnr_sum += pending_ping.remote_snr;
}

// Prints hundredths as "[-]W.FF". Not %f: RP2040 builds link newlib-nano without
// float printf, where %f prints nothing at all, and pulling it in costs ~7 KB of
// flash. SNRs are quarter-dB integers anyway, so this is exact.
static char* printCentis(char* p, int32_t centis) {
  uint32_t a = centis < 0 ? (uint32_t)(-centis) : (uint32_t)centis;
  return p + sprintf(p, "%s%lu.%02lu", centis < 0 ? "-" : "",
                     (unsigned long)(a / 100), (unsigned long)(a % 100));
}

// Mean of quarter-dB samples, in hundredths, rounded half away from zero.
static int32_t avgQuarterCentis(int32_t sum, uint16_t n) {
  int32_t num = sum * 25;
  return (num >= 0 ? num + n / 2 : num - n / 2) / n;
}

// One per-ping result line. For a single ping (count==1) the legacy format is preserved.
void MyMesh::formatPingLine(char* out) const {
  char* p = out;
  if (pending_ping.count > 1) {
    p += sprintf(p, "seq=%u/%u ", (unsigned)pending_ping.seq, (unsigned)pending_ping.count);
  }
  if (!pending_ping.success) {
    strcpy(p, "timeout");
    return;
  }
  p += sprintf(p, "rtt=%lums snr_rx=", pending_ping.last_rtt);
  p = printCentis(p, pending_ping.local_snr * 25);
  p += sprintf(p, " snr_tx=");
  printCentis(p, pending_ping.remote_snr * 25);
}

// Global summary over the whole session.
void MyMesh::formatPingSummary(char* out) const {
  uint16_t sent = pending_ping.seq;   // pings actually transmitted
  uint16_t recv = pending_ping.recv;
  uint16_t lost = sent - recv;
  uint32_t loss_permille = (sent == 0) ? 0 : ((uint32_t)lost * 1000UL) / sent;

  char* p = out;
  p += sprintf(p, "--- stats: sent=%u recv=%u loss=%lu.%lu%%",
               (unsigned)sent, (unsigned)recv,
               (unsigned long)(loss_permille / 10), (unsigned long)(loss_permille % 10));
  if (recv > 0) {
    p += sprintf(p, " rtt=%lu/%lu/%lu ms",
                 pending_ping.rtt_min, pending_ping.rtt_sum / recv, pending_ping.rtt_max);
    p += sprintf(p, " snr_rx=");
    p = printCentis(p, pending_ping.lsnr_min * 25);
    *p++ = '/';
    p = printCentis(p, avgQuarterCentis(pending_ping.lsnr_sum, recv));
    *p++ = '/';
    p = printCentis(p, pending_ping.lsnr_max * 25);
    p += sprintf(p, " snr_tx=");
    p = printCentis(p, pending_ping.rsnr_min * 25);
    *p++ = '/';
    p = printCentis(p, avgQuarterCentis(pending_ping.rsnr_sum, recv));
    *p++ = '/';
    printCentis(p, pending_ping.rsnr_max * 25);
  }
}

// Writes one line of an async reply to the local console the command came from.
void MyMesh::writeLocalReply(void (*sink)(const char* reply), const char* line) {
  if (sink) {
    sink(line);
  } else {
    Serial.print("  -> "); Serial.println(line);   // same framing as the serial CLI in main.cpp
  }
}

// Sends one line of an asynchronous CLI session (ping, trace) to whoever started it: the
// local console, or the remote requester (one CLI-data datagram, scoped like the request).
// Returns 1 when written/queued, 0 when the packet pool is momentarily empty, and -1 when
// the remote requester is no longer known.
int MyMesh::sendAsyncCliLine(const AsyncCliOwner& owner, const char* text) {
  ClientInfo* client = NULL;
  if (owner.reply_remote) {
    client = acl.getClient(owner.requester.pub_key, PUB_KEY_SIZE);
    if (client == NULL) return -1;
  }

  uint8_t temp[5 + CommonCLI::MAX_CMD_PREFIX_LEN + 161];
  char* reply = (char*)&temp[5];
  StrHelper::strncpy(reply, owner.cli_prefix, CommonCLI::MAX_CMD_PREFIX_LEN + 1);
  StrHelper::strncpy(reply + strlen(reply), text, 161);

  if (!owner.reply_remote) {
    writeLocalReply(owner.local_out, reply);
    return 1;
  }

  int text_len = strlen(reply);
  uint32_t timestamp = getRTCClock()->getCurrentTimeUnique();
  memcpy(temp, &timestamp, 4);
  temp[4] = (TXT_TYPE_CLI_DATA << 2);

  auto pkt = createDatagram(PAYLOAD_TYPE_TXT_MSG, client->id, client->shared_secret, temp, 5 + text_len);
  if (pkt == NULL) return 0;
  if (client->out_path_len == OUT_PATH_UNKNOWN) {
    // scope it like the request, as an immediate CLI reply would have been (a Region
    // removed since then falls back to the default scope)
    const RegionEntry* req_region = owner.req_has_region ? region_map.findById(owner.req_region_id) : NULL;
    sendFloodReplyFor(req_region, pkt, CLI_REPLY_DELAY_MILLIS, owner.requester_path_hash_size);
  } else {
    sendDirect(pkt, client->out_path, client->out_path_len, CLI_REPLY_DELAY_MILLIS);
  }
  return 1;
}

// Reports a per-ping line or the summary to whoever started the session.
void MyMesh::sendPingLine(bool summary) {
  char text[161];
  if (summary) {
    formatPingSummary(text);
  } else {
    formatPingLine(text);
  }
  if (sendAsyncCliLine(pending_ping.owner, text) < 0) {
    endPingSession();   // requester is gone
  }
}

// Drives a session forward after one ping completes (success or timeout).
void MyMesh::completePingAndAdvance() {
  accumulatePingStats();
  sendPingLine(false);   // independent per-ping result
  if (!pending_ping.session_active) return;  // requester is gone

  if (pending_ping.seq < pending_ping.count) {
    pending_ping.next_at = futureMillis(PING_INTERVAL_MILLIS);  // pace the next ping
    pending_ping.next_pending = true;
  } else {
    // a single local ping keeps its legacy one-line reply
    if (pending_ping.owner.reply_remote || pending_ping.count > 1) sendPingLine(true);  // global summary
    endPingSession();
  }
}

// Cancels the session in progress, summarising what completed so far to its owner.
void MyMesh::stopPingSession() {
  if (pending_ping.active) {   // the ping still in flight was neither answered nor lost
    pending_ping.active = false;
    pending_ping.seq--;
  }
  if (pending_ping.owner.reply_remote || pending_ping.count > 1) sendPingLine(true);
  endPingSession();
}

void MyMesh::endPingSession() {
  pending_ping.session_active = false;
  pending_ping.active = false;
  pending_ping.owner.reply_remote = false;
  pending_ping.next_pending = false;
  pending_ping.owner.cli_prefix[0] = 0;
}

/* ----------------------- trace (flood route discovery) ------------------ */

// Starts a session and writes its first line to 'reply' (the immediate CLI reply). Nothing
// is transmitted from here: loop() sends the probes, collects the PATH replies and reports.
bool MyMesh::startTraceSession(const mesh::Identity& target, bool reply_remote, const char* cli_prefix,
                               char* reply) {
  if (pending_trace.session_active) {
    strcpy(reply, "Err - trace busy");
    return false;
  }
  if (pending_ping.session_active) {   // one long-running session at a time
    strcpy(reply, "Err - ping in progress ('ping stop' to cancel)");
    return false;
  }

  memset(&pending_trace, 0, sizeof(pending_trace));
  pending_trace.session_active = true;
  pending_trace.phase = TRACE_PHASE_PROBE;
  captureCliOwner(pending_trace.owner, reply_remote, cli_prefix);
  pending_trace.target = target;
  self_id.calcSharedSecret(pending_trace.target_secret, target);
  pending_trace.started_at = millis();
  pending_trace.hard_deadline = futureMillis(TRACE_SESSION_MAX_MILLIS);
  pending_trace.next_probe_at = futureMillis(reply_remote ? TRACE_REMOTE_START_DELAY_MILLIS : 0);

  char target_hex[TRACE_NODE_HASH_SIZE * 2 + 1];
  mesh::Utils::toHex(target_hex, target.pub_key, TRACE_NODE_HASH_SIZE);
  sprintf(reply, "trace %s: flooding %u login probes, routes follow (max %us)", target_hex,
          (unsigned)TRACE_DISCOVERY_PROBES, (unsigned)(TRACE_SESSION_MAX_MILLIS / 1000));
  return true;
}

mesh::Packet* MyMesh::createTraceDiscoveryProbe(uint32_t tag) {
  // A simple_repeater reads its password at byte 4, which stays empty. A room server reads a
  // sync_since value at bytes 4..7 and its password at byte 8: use a non-empty discriminator there
  // (and a future sync timestamp) so it does not mistake trace for an empty-password full-history
  // login. A room explicitly configured allow_read_only may still accept any password by policy.
  uint8_t data[TRACE_LOGIN_DATA_LEN] = {0};
  memcpy(data, &tag, sizeof(tag));
  data[5] = data[6] = data[7] = 0xFF;
  data[8] = 0x01;
  return createAnonDatagram(PAYLOAD_TYPE_ANON_REQ, self_id, pending_trace.target,
                            pending_trace.target_secret, data, sizeof(data));
}

// True for one of this session's probes (unsent_only: one that has not been transmitted yet).
bool MyMesh::isPendingTraceProbe(const mesh::Packet* packet, bool unsent_only) const {
  if (!packet || !pending_trace.session_active || pending_trace.phase != TRACE_PHASE_PROBE
      || !packet->isRouteFlood()) return false;
  if (packet->getPayloadType() != PAYLOAD_TYPE_ANON_REQ) return false;

  uint8_t packet_hash[MAX_HASH_SIZE];
  packet->calculatePacketHash(packet_hash);
  for (uint8_t i = 0; i < pending_trace.sent_count; i++) {
    const TraceProbeRec& rec = pending_trace.sent[i];
    if (rec.active && (!unsent_only || !rec.transmitted)
        && memcmp(rec.packet_hash, packet_hash, MAX_HASH_SIZE) == 0) return true;
  }
  return false;
}

// Stores one authenticated login PATH: out_path/out_path_len is the outward path the target
// received (from the encrypted body), the packet's own path is the return it travelled.
void MyMesh::recordTraceResponse(mesh::Packet* packet, const uint8_t* out_path, uint8_t out_path_len) {
  if (!mesh::Packet::isValidPathLen(out_path_len)
      || !mesh::Packet::isValidPathLen(packet->path_len)) return;
  // path_len is a packed descriptor, not a byte count
  uint8_t out_bytes = (out_path_len & 63) * ((out_path_len >> 6) + 1);
  uint8_t back_bytes = packet->getPathByteLen();
  if (out_bytes > MAX_PATH_SIZE || back_bytes > MAX_PATH_SIZE) return;

  pending_trace.responses_received++;
  TraceResult* result = NULL;
  for (uint8_t i = 0; i < pending_trace.routes_found; i++) {
    TraceResult& candidate = pending_trace.results[i];
    if (candidate.out_path_len == out_path_len && candidate.back_path_len == packet->path_len
        && memcmp(candidate.out_path, out_path, out_bytes) == 0
        && memcmp(candidate.back_path, packet->path, back_bytes) == 0) {
      result = &candidate;
      break;
    }
  }

  if (result == NULL) {
    if (pending_trace.routes_found >= TRACE_MAX_RESULTS) return;
    result = &pending_trace.results[pending_trace.routes_found++];
    memset(result, 0, sizeof(*result));
    result->out_path_len = out_path_len;
    memcpy(result->out_path, out_path, out_bytes);
    result->back_path_len = packet->path_len;
    memcpy(result->back_path, packet->path, back_bytes);
  }

  result->replies++;
  result->last_snr = (int8_t)(packet->getSNR() * 4.0f);
}

void MyMesh::sendNextTraceProbe() {
  if (pending_trace.next_probe >= TRACE_DISCOVERY_PROBES || pending_trace.sent_count >= TRACE_DISCOVERY_PROBES) {
    return;
  }

  uint32_t tag = getRTCClock()->getCurrentTimeUnique();
  mesh::Packet* packet = createTraceDiscoveryProbe(tag);
  if (packet == NULL) {   // packet pool momentarily empty
    if (pending_trace.pool_misses < 0xFF) pending_trace.pool_misses++;
    pending_trace.next_probe_at = futureMillis(1000);
    return;
  }

  // recorded before it is queued: onFloodQueued() must already recognise it
  TraceProbeRec* rec = &pending_trace.sent[pending_trace.sent_count++];
  memset(rec, 0, sizeof(*rec));
  rec->active = true;
  packet->calculatePacketHash(rec->packet_hash);
  pending_trace.next_probe++;
  pending_trace.tx_pending = true;

  uint8_t hash_size = _prefs.path_hash_mode + 1;
  if (hash_size < 1 || hash_size > 3) hash_size = PATH_HASH_SIZE;
  sendFloodScoped(default_scope, packet, 0, hash_size);
}

// Called from logTx()/logTxFail(): the probe timers run from the real transmission, so a
// probe held back by the duty cycle or a busy channel does not eat its own reply window.
void MyMesh::noteTraceTx(mesh::Packet* packet, bool success) {
  if (!isPendingTraceProbe(packet, true)) return;

  uint8_t packet_hash[MAX_HASH_SIZE];
  packet->calculatePacketHash(packet_hash);
  TraceProbeRec* rec = NULL;
  for (uint8_t i = 0; i < pending_trace.sent_count; i++) {
    if (pending_trace.sent[i].active && !pending_trace.sent[i].transmitted
        && memcmp(pending_trace.sent[i].packet_hash, packet_hash, MAX_HASH_SIZE) == 0) {
      rec = &pending_trace.sent[i];
      break;
    }
  }
  if (rec == NULL) return;

  pending_trace.tx_pending = false;
  if (!success) {
    // A radio failure did not put a discovery probe on air. Reuse this slot (always the last
    // one: a single probe is queued at a time) so the command still attempts three actual
    // floods, bounded by the session hard deadline.
    memset(rec, 0, sizeof(*rec));
    if (pending_trace.sent_count > 0) pending_trace.sent_count--;
    if (pending_trace.next_probe > 0) pending_trace.next_probe--;
    if (pending_trace.tx_failures < 0xFF) pending_trace.tx_failures++;
    pending_trace.next_probe_at = futureMillis(1000);
    return;
  }

  rec->transmitted = true;
  rec->expires_at = futureMillis(TRACE_REPLY_TIMEOUT_MILLIS);
  pending_trace.probes_sent++;
  pending_trace.next_probe_at = futureMillis(TRACE_PROBE_INTERVAL_MILLIS);
  if (!pending_trace.has_deadline || (int32_t)(rec->expires_at - pending_trace.deadline) > 0) {
    pending_trace.deadline = rec->expires_at;
    pending_trace.has_deadline = true;
  }

  // progress goes to a local console only: sending it to a remote requester would put our
  // own transmissions in the middle of the replies being collected
  if (!pending_trace.owner.reply_remote) {
    char line[TRACE_LINE_MAX];
    sprintf(line, "probe %u/%u sent", (unsigned)pending_trace.probes_sent, (unsigned)TRACE_DISCOVERY_PROBES);
    sendAsyncCliLine(pending_trace.owner, line);
  }
}

// Withdraws the probe still waiting in the TX queue, if any.
void MyMesh::cancelPendingTraceTx() {
  if (!pending_trace.tx_pending) return;

  TraceProbeRec* rec = NULL;
  for (uint8_t i = 0; i < pending_trace.sent_count; i++) {
    if (pending_trace.sent[i].active && !pending_trace.sent[i].transmitted) {
      rec = &pending_trace.sent[i];
      break;
    }
  }
  if (rec) {
    int count = _mgr->getOutboundTotal();
    for (int i = 0; i < count; i++) {
      mesh::Packet* queued = _mgr->getOutboundByIdx(i);
      if (!queued || !queued->isRouteFlood()) continue;
      if (queued->getPayloadType() != PAYLOAD_TYPE_ANON_REQ) continue;
      uint8_t packet_hash[MAX_HASH_SIZE];
      queued->calculatePacketHash(packet_hash);
      if (memcmp(packet_hash, rec->packet_hash, MAX_HASH_SIZE) == 0) {
        mesh::Packet* removed = _mgr->removeOutboundByIdx(i);
        if (removed) releasePacket(removed);
        break;
      }
    }
    rec->active = false;
  }
  pending_trace.tx_pending = false;
  if (pending_trace.tx_failures < 0xFF) pending_trace.tx_failures++;
}

// Drives the session from loop(): never blocks.
void MyMesh::driveTrace() {
  if (pending_trace.phase == TRACE_PHASE_REPORT) {
    if (!pending_trace.owner.reply_remote) {
      // a local console takes the whole report at once (bounded: it cannot fail to progress)
      for (uint8_t n = 0; n < 64 && pending_trace.session_active; n++) {
        sendNextTraceReportLine();
      }
      endTraceSession();
    } else if (millisHasNowPassed(pending_trace.report_deadline)) {
      sendAsyncCliLine(pending_trace.owner, "Err - trace report incomplete (timeout)");
      endTraceSession();
    } else if (millisHasNowPassed(pending_trace.next_report_at)) {
      bool queued = sendNextTraceReportLine();
      if (pending_trace.session_active) {
        pending_trace.next_report_at = futureMillis(queued ? TRACE_LINE_DELAY_MILLIS
                                                          : TRACE_REPORT_RETRY_MILLIS);
      }
    }
    return;
  }
  if (pending_trace.phase != TRACE_PHASE_PROBE) return;

  if (millisHasNowPassed(pending_trace.hard_deadline)) {
    cancelPendingTraceTx();
    finishTrace();
    return;
  }
  if (pending_trace.tx_pending) return;   // waiting for the radio: see noteTraceTx()
  if (pending_trace.next_probe < TRACE_DISCOVERY_PROBES) {
    if (millisHasNowPassed(pending_trace.next_probe_at)) sendNextTraceProbe();
  } else if (!pending_trace.has_deadline || millisHasNowPassed(pending_trace.deadline)
             || pending_trace.responses_received >= pending_trace.probes_sent) {
    // every probe got its (single) reply: nothing more can arrive, no need to wait the window out
    finishTrace();
  }
}

// Ends the probe phase and hands over to the report.
void MyMesh::finishTrace() {
  pending_trace.elapsed_ms = millis() - pending_trace.started_at;
  if (pending_trace.routes_found == 0) {
    if (pending_trace.probes_sent == 0 && pending_trace.pool_misses > 0) {
      pending_trace.fail = TRACE_FAIL_POOL;
    } else if (pending_trace.probes_sent == 0 && pending_trace.tx_failures > 0) {
      pending_trace.fail = TRACE_FAIL_TX;
    } else {
      pending_trace.fail = TRACE_FAIL_NO_ROUTE;
    }
  }
  pending_trace.phase = TRACE_PHASE_REPORT;
  pending_trace.report_candidate = pending_trace.report_part = pending_trace.report_path_pos = 0;
  pending_trace.next_report_at = futureMillis(0);
  pending_trace.report_deadline = futureMillis(TRACE_REPORT_MAX_MILLIS);
}

void MyMesh::formatTraceRouteHeader(char* out, size_t out_sz, const TraceResult& result, uint8_t route_no) const {
  char node[TRACE_NODE_HASH_SIZE * 2 + 1];
  mesh::Utils::toHex(node, pending_trace.target.pub_key, TRACE_NODE_HASH_SIZE);
  int n = snprintf(out, out_sz - 12, "route %u/%u node=%s replies=%u last_snr=",   // 12: room for the SNR
                   (unsigned)route_no, (unsigned)pending_trace.routes_found, node, (unsigned)result.replies);
  if (n > 0 && (size_t)n < out_sz - 12) printCentis(out + n, result.last_snr * 25);   // not %f: see printCentis()
}

// One line of relay hashes of a leg, from hop 'start'. Returns the next hop to print,
// which equals the leg's hop count once it is complete.
uint8_t MyMesh::formatTracePathChunk(char* out, size_t out_sz, const TraceResult& result,
                                     bool back, uint8_t start) const {
  // path_len is a packed descriptor: hash count in the low 6 bits, hash size above
  uint8_t path_len = back ? result.back_path_len : result.out_path_len;
  const uint8_t* path = back ? result.back_path : result.out_path;
  uint8_t count = path_len & 63;
  uint8_t hash_size = (path_len >> 6) + 1;
  char* p = out;
  char* limit = out + out_sz - 8;   // keeps room for " .." and the terminator
  p += sprintf(p, "%s%s:", back ? "back" : "out", start ? "+" : " ");

  if (count == 0) {
    strcpy(p, " direct");
    return 0;
  }
  uint8_t pos = start;
  while (pos < count && (pos + 1) * hash_size <= MAX_PATH_SIZE && p + 1 + hash_size * 2 < limit) {
    *p++ = (pos == start) ? ' ' : '/';
    mesh::Utils::toHex(p, &path[pos * hash_size], hash_size);
    p += hash_size * 2;
    pos++;
  }
  if (pos < count) strcpy(p, " ..");
  else *p = 0;
  return pos;
}

void MyMesh::formatTraceSummary(char* out, size_t out_sz) const {
  const char* cut = pending_trace.stopped ? " (stopped)" : "";
  if (pending_trace.routes_found > 0) {
    snprintf(out, out_sz, "--- trace: routes=%u responses=%u probes=%u elapsed=%lus%s",
             (unsigned)pending_trace.routes_found, (unsigned)pending_trace.responses_received,
             (unsigned)pending_trace.probes_sent, (unsigned long)(pending_trace.elapsed_ms / 1000), cut);
  } else if (pending_trace.stopped) {
    snprintf(out, out_sz, "--- trace: stopped, no reply yet (%u probes sent)", (unsigned)pending_trace.probes_sent);
  } else if (pending_trace.fail == TRACE_FAIL_POOL) {
    snprintf(out, out_sz, "Err - packet pool empty (%u attempts)", (unsigned)pending_trace.pool_misses);
  } else if (pending_trace.fail == TRACE_FAIL_TX) {
    snprintf(out, out_sz, "Err - radio queue/send failed (%u attempts)", (unsigned)pending_trace.tx_failures);
  } else {
    snprintf(out, out_sz, "--- trace: no route found - target unreachable or guest login refused (%u probes)",
             (unsigned)pending_trace.probes_sent);
  }
}

// Emits the next line of the report (a route header, a chunk of one of its two legs, or
// the closing summary, which ends the session). Returns false when the line could not be
// queued and must be tried again.
bool MyMesh::sendNextTraceReportLine() {
  char line[TRACE_LINE_MAX];
  bool is_summary = pending_trace.report_candidate >= pending_trace.routes_found;
  uint8_t next_pos = 0;

  if (is_summary) {
    formatTraceSummary(line, sizeof(line));
  } else {
    const TraceResult& result = pending_trace.results[pending_trace.report_candidate];
    if (pending_trace.report_part == 0) {
      formatTraceRouteHeader(line, sizeof(line), result, pending_trace.report_candidate + 1);
    } else {
      next_pos = formatTracePathChunk(line, sizeof(line), result, pending_trace.report_part == 2,
                                      pending_trace.report_path_pos);
    }
  }

  int sent = sendAsyncCliLine(pending_trace.owner, line);
  if (sent < 0) {   // requester is gone
    endTraceSession();
    return false;
  }
  if (sent == 0) return false;   // packet pool momentarily empty

  if (is_summary) {
    endTraceSession();
  } else if (pending_trace.report_part == 0) {
    pending_trace.report_part = 1;   // outward leg next
    pending_trace.report_path_pos = 0;
  } else {
    const TraceResult& result = pending_trace.results[pending_trace.report_candidate];
    uint8_t count = (pending_trace.report_part == 2 ? result.back_path_len : result.out_path_len) & 63;
    if (next_pos >= count || next_pos <= pending_trace.report_path_pos) {   // leg complete (or no progress)
      pending_trace.report_path_pos = 0;
      if (pending_trace.report_part == 1) {
        pending_trace.report_part = 2;   // return leg next
      } else {
        pending_trace.report_part = 0;
        pending_trace.report_candidate++;
      }
    } else {
      pending_trace.report_path_pos = next_pos;   // long path: continues on a "+" line
    }
  }
  return true;
}

// Cancels the session in progress, reporting what was collected so far to its owner.
void MyMesh::stopTraceSession() {
  if (pending_trace.phase != TRACE_PHASE_PROBE) {   // already reporting: just cut it short
    endTraceSession();
    return;
  }
  cancelPendingTraceTx();
  pending_trace.stopped = true;
  finishTrace();
  if (!pending_trace.owner.reply_remote) driveTrace();   // local: print it now, before the "OK"
}

void MyMesh::endTraceSession() {
  memset(pending_trace.target_secret, 0, sizeof(pending_trace.target_secret));
  memset(pending_trace.sent, 0, sizeof(pending_trace.sent));
  pending_trace.sent_count = 0;
  pending_trace.session_active = false;
  pending_trace.tx_pending = false;
  pending_trace.phase = TRACE_PHASE_IDLE;
  pending_trace.owner.reply_remote = false;
  pending_trace.owner.cli_prefix[0] = 0;
}

void MyMesh::loadOtherPrefs() {
  // Always start from compile-time defaults so missing fields fall back gracefully.
  _other_prefs.flood_max_retries = FLOOD_RETRY_MAX_RETRANSMITS;
  _other_prefs.flood_timeout_ms  = FLOOD_RETRY_CONFIRM_WINDOW_MS;

  if (!_fs || !_fs->exists(OTHER_PREFS_FILE)) return;

#if defined(RP2040_PLATFORM)
  File f = _fs->open(OTHER_PREFS_FILE, "r");
#else
  File f = _fs->open(OTHER_PREFS_FILE);
#endif
  if (!f) return;

  uint8_t ver = 0;
  if (f.read(&ver, 1) != 1 || ver != OTHER_PREFS_VERSION) { f.close(); return; }

  f.read(&_other_prefs.flood_max_retries, sizeof(_other_prefs.flood_max_retries));
  f.read((uint8_t*)&_other_prefs.flood_timeout_ms, sizeof(_other_prefs.flood_timeout_ms));
  f.close();

  // Sanitize to prevent out-of-range values from a corrupted file.
  _other_prefs.flood_max_retries = constrain((int)_other_prefs.flood_max_retries, 0, 10);
  _other_prefs.flood_timeout_ms  = (uint16_t)constrain((int)_other_prefs.flood_timeout_ms, 500, 10000);
}

void MyMesh::saveOtherPrefs() {
  if (!_fs) return;

#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  _fs->remove(OTHER_PREFS_FILE);
  File f = _fs->open(OTHER_PREFS_FILE, FILE_O_WRITE);
#elif defined(RP2040_PLATFORM)
  File f = _fs->open(OTHER_PREFS_FILE, "w");
#else
  File f = _fs->open(OTHER_PREFS_FILE, "w", true);
#endif
  if (!f) return;

  uint8_t ver = OTHER_PREFS_VERSION;
  f.write(&ver, 1);
  f.write(&_other_prefs.flood_max_retries, sizeof(_other_prefs.flood_max_retries));
  f.write((uint8_t*)&_other_prefs.flood_timeout_ms, sizeof(_other_prefs.flood_timeout_ms));
  f.close();
}

void MyMesh::clearFloodRetryState() {
  memset(_flood_retry, 0, sizeof(_flood_retry));
  _flood_retry_tracked = 0;
  _flood_retry_confirmed = 0;
  _flood_retry_failed = 0;
  _flood_retry_retransmits = 0;
  _flood_retry_fail_streak = 0;
}

// True once enough floods in a row went unconfirmed: nobody downstream relays
// what we send, so retransmitting it only burns airtime.
bool MyMesh::floodRetryIsLeaf() const {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  return _flood_retry_fail_streak >= FLOOD_RETRY_LEAF_STREAK;
#else
  return false;
#endif
}

void MyMesh::onFloodQueued(const mesh::Packet* packet, uint8_t priority, uint32_t delay_ms) {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  // Track floods WE ORIGINATE (not just forwards) so that if no repeater is heard
  // relaying them within the confirm window, we retransmit up to flood_max_retries times.
  // (Adverts and PATH packets are excluded in trackFloodForward(), for forwards too.)
  // Trace probes are not tracked: a retry is the very same packet, which every relay that
  // saw the first copy drops, and the trace already sends several distinct probes. Leaving
  // them out also keeps a measurement from feeding the retry stats and the leaf heuristic.
  if (isPendingTraceProbe(packet, true)) return;
  // Synthesise a DispatcherAction that trackFloodForward() expects:
  //   bits[31:24] = priority + 1   (slot.priority = (action>>24)-1)
  //   bits[23:0]  = initial delay  (base_delay for next_retry_at calculation)
  mesh::DispatcherAction action = ACTION_RETRANSMIT_DELAYED(priority, delay_ms);
  trackFloodForward(packet, action);
#else
  (void)packet; (void)priority; (void)delay_ms;
#endif
}

void MyMesh::trackFloodForward(const mesh::Packet* pkt, mesh::DispatcherAction action) {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  if (_other_prefs.flood_max_retries == 0) return;   // switched off at runtime

  // Adverts and PATH packets are never retried, whether we originate or forward
  // them: adverts are periodic, PATH packets are low-priority helpers.
  uint8_t type = pkt->getPayloadType();
  if (type == PAYLOAD_TYPE_ADVERT || type == PAYLOAD_TYPE_PATH) return;

  const int n_slots = (int)(sizeof(_flood_retry) / sizeof(_flood_retry[0]));
  uint8_t hash[MAX_HASH_SIZE];
  pkt->calculatePacketHash(hash);

  int use_idx = -1;
  for (int i = 0; i < n_slots; i++) {
    if (_flood_retry[i].active && memcmp(_flood_retry[i].hash, hash, MAX_HASH_SIZE) == 0) {
      use_idx = i;
      break;
    }
    if (!_flood_retry[i].active && use_idx < 0) {
      use_idx = i;
    }
  }
  if (use_idx < 0) {
    // No free slot; replace the oldest. Ages are compared as elapsed time, which
    // stays correct across a millis() rollover. The evicted flood is resolved
    // neither way: it stays in 'trk' but counts as neither ok nor fail.
    unsigned long now = millis();
    use_idx = 0;
    for (int i = 1; i < n_slots; i++) {
      if ((unsigned long)(now - _flood_retry[i].created_at) > (unsigned long)(now - _flood_retry[use_idx].created_at)) {
        use_idx = i;
      }
    }
  }

  auto& slot = _flood_retry[use_idx];
  slot.raw_len = pkt->writeTo(slot.raw);
  if (slot.raw_len == 0) {
    slot.active = 0;
    return;
  }

  memcpy(slot.hash, hash, MAX_HASH_SIZE);
  slot.active = 1;
  slot.on_air = 0;
  slot.retries_sent = 0;
  slot.priority = (action >> 24) - 1;
  slot.created_at = millis();
  // Where our own copy sits in the path. A copy heard later counts as a relay of
  // OUR transmission only if it carries more hops than this one - see markFloodHeard().
  slot.own_hops = pkt->getPathHashCount();
  slot.hash_size = pkt->getPathHashSize();

  uint32_t base_delay = action & 0xFFFFFF;
  uint32_t est_airtime = _radio->getEstAirtimeFor(pkt->getRawLength());
  uint32_t wait_ms = est_airtime * (uint32_t)FLOOD_RETRY_AIRTIME_FACTOR;
  if (wait_ms < (uint32_t)_other_prefs.flood_timeout_ms) {
    wait_ms = (uint32_t)_other_prefs.flood_timeout_ms;
  }
  slot.wait_ms = wait_ms;
  // The confirm window starts when the packet has actually been transmitted
  // (markFloodSent). Until then this is only a bound on the time spent queued.
  slot.next_retry_at = futureMillis(base_delay + FLOOD_RETRY_QUEUE_TIMEOUT_MS);

  _flood_retry_tracked++;
#else
  (void)pkt;
  (void)action;
#endif
}

// Called when a packet has left the radio. Starts (or restarts, after a retry)
// the confirm window of the matching slot from the real end of transmission, so
// a packet held back by the duty cycle or a busy channel is not retried while
// its first copy is still waiting in the queue.
void MyMesh::markFloodSent(const mesh::Packet* pkt) {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  if (!pkt->isRouteFlood()) return;

  FloodRetryEntry* waiting = NULL;
  for (auto& slot : _flood_retry) {
    if (slot.active && !slot.on_air) { waiting = &slot; break; }
  }
  if (waiting == NULL) return;   // nothing queued: skip the hash

  uint8_t hash[MAX_HASH_SIZE];
  pkt->calculatePacketHash(hash);
  for (auto& slot : _flood_retry) {
    if (!slot.active || slot.on_air || memcmp(slot.hash, hash, MAX_HASH_SIZE) != 0) continue;
    slot.on_air = 1;
    slot.next_retry_at = futureMillis(slot.wait_ms);
    break;
  }
#else
  (void)pkt;
#endif
}

void MyMesh::markFloodHeard(const mesh::Packet* pkt) {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  bool any = false;
  for (auto& slot : _flood_retry) {
    if (slot.active) { any = true; break; }
  }
  if (!any) return;   // skip the hash

  uint8_t hash[MAX_HASH_SIZE];
  pkt->calculatePacketHash(hash);

  for (int i = 0; i < (int)(sizeof(_flood_retry) / sizeof(_flood_retry[0])); i++) {
    auto& slot = _flood_retry[i];
    if (!slot.active || memcmp(slot.hash, hash, MAX_HASH_SIZE) != 0) {
      continue;
    }

    // A copy proves our transmission was received only if it travelled THROUGH
    // us: it has more hops than the copy we sent, and the hop at our position is
    // ours. A copy with as many hops or fewer came from upstream or from a
    // sibling relay of the same flood, and says nothing about our own transmit.
    // path_len packs the hash size in its top bits: always go through the
    // accessors, never use it as a byte count.
    uint8_t hops = pkt->getPathHashCount();
    uint8_t sz = pkt->getPathHashSize();
    bool relayed_ours = false;
    if (hops > slot.own_hops) {
      if (slot.own_hops == 0) {
        relayed_ours = true;   // we originated it: any copy with a hop in it descends from ours
      } else if (sz == slot.hash_size) {
        relayed_ours = self_id.isHashMatch(&pkt->path[(slot.own_hops - 1) * sz], sz);
      }
    }

    if (relayed_ours) {
      slot.active = 0;
      _flood_retry_confirmed++;
      _flood_retry_fail_streak = 0;   // someone is downstream: retries are worth it again
    }
    break;
  }
#else
  (void)pkt;
#endif
}

void MyMesh::processFloodRetries() {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  if (board.isOTASessionActive()) {
    // Each retry is a transmit the node cannot receive through, landing in the
    // middle of a firmware update stream. Drop them rather than defer: a flood
    // retried minutes later, after the transfer, is no use to anyone.
    for (auto& slot : _flood_retry) slot.active = 0;
    return;
  }
  for (int i = 0; i < (int)(sizeof(_flood_retry) / sizeof(_flood_retry[0])); i++) {
    auto& slot = _flood_retry[i];
    if (!slot.active || !millisHasNowPassed(slot.next_retry_at)) {
      continue;
    }

    if (!slot.on_air) {
      // Still not transmitted after FLOOD_RETRY_QUEUE_TIMEOUT_MS: the channel is
      // saturated or the packet was dropped. Adding copies would make it worse.
      // Not a link failure, so it is not counted as one.
      slot.active = 0;
      continue;
    }

    // The confirm window closed without hearing a relay of our copy.
    if (slot.retries_sent >= _other_prefs.flood_max_retries || floodRetryIsLeaf()) {
      slot.active = 0;
      _flood_retry_failed++;
      if (_flood_retry_fail_streak < 0xFF) _flood_retry_fail_streak++;
      continue;
    }

    mesh::Packet* retry = obtainNewPacket();
    if (retry && retry->readFrom(slot.raw, slot.raw_len)) {
      uint32_t gap = FLOOD_RETRY_GAP_MIN_MS;
      if (FLOOD_RETRY_GAP_MAX_MS > FLOOD_RETRY_GAP_MIN_MS) {
        gap = getRNG()->nextInt(FLOOD_RETRY_GAP_MIN_MS, FLOOD_RETRY_GAP_MAX_MS + 1);
      }
      sendPacket(retry, slot.priority, gap);
      slot.retries_sent++;
      _flood_retry_retransmits++;
      // Back to "queued": the next window starts when this copy is on the air.
      slot.on_air = 0;
      slot.next_retry_at = futureMillis(gap + FLOOD_RETRY_QUEUE_TIMEOUT_MS);
    } else {
      // Packet pool exhausted (or the stored frame no longer parses): the node
      // is overloaded, give this flood up rather than spin on it.
      if (retry) releasePacket(retry);
      slot.active = 0;
    }
  }
#endif
}

uint8_t MyMesh::handleLoginReq(const mesh::Identity& sender, const uint8_t* secret, uint32_t sender_timestamp, const uint8_t* data, bool is_flood) {
  ClientInfo* client = NULL;
  if (data[0] == 0) {   // blank password, just check if sender is in ACL
    client = acl.getClient(sender.pub_key, PUB_KEY_SIZE);
    if (client == NULL) {
    #if MESH_DEBUG
      MESH_DEBUG_PRINTLN("Login, sender not in ACL");
    #endif
    }
  }
  if (client == NULL) {
    uint8_t perms;
    if (strcmp((char *)data, _prefs.password) == 0) { // check for valid admin password
      perms = PERM_ACL_ADMIN;
    } else if (_prefs.ro_password[0] && strcmp((char *)data, _prefs.ro_password) == 0) { // check read-only password
      perms = PERM_ACL_READ_ONLY;
    } else if (strcmp((char *)data, _prefs.guest_password) == 0) { // check guest password
      perms = PERM_ACL_GUEST;
    } else {
#if MESH_DEBUG
      MESH_DEBUG_PRINTLN("Invalid password: %s", data);
#endif
      return 0;
    }

    bool shared_pw = perms != PERM_ACL_ADMIN;
    client = acl.putClient(sender, 0, shared_pw);  // add to contacts (if not already known)
    if (client == NULL) return 0;
    if (sender_timestamp <= client->last_timestamp) {
      MESH_DEBUG_PRINTLN("Possible login replay attack!");
      return 0;  // FATAL: client table is full -OR- replay attack
    }

    MESH_DEBUG_PRINTLN("Login success!");
    client->last_timestamp = sender_timestamp;
    if (!shared_pw || client->permissions == 0 || client->shared_login) {  // shared passwords don't change saved entries
      client->permissions &= ~PERM_ACL_ROLE_MASK;
      client->permissions |= perms;
      client->shared_login = shared_pw;
    }
    memcpy(client->shared_secret, secret, PUB_KEY_SIZE);

    if (!shared_pw) {   // keep number of FS writes to a minimum
      dirty_contacts_expiry = futureMillis(LAZY_CONTACTS_WRITE_DELAY);
    }
  }
  client->last_activity = getRTCClock()->getCurrentTime();

  if (is_flood) {
    client->out_path_len = OUT_PATH_UNKNOWN;  // need to rediscover out_path
  }

  uint32_t now = getRTCClock()->getCurrentTimeUnique();
  memcpy(reply_data, &now, 4);   // response packets always prefixed with timestamp
  reply_data[4] = RESP_SERVER_LOGIN_OK;
  reply_data[5] = 0;  // Legacy: was recommended keep-alive interval (secs / 16)
  reply_data[6] = client->isAdmin() ? 1 : 0;
  reply_data[7] = client->permissions;
  getRNG()->random(&reply_data[8], 4);   // random blob to help packet-hash uniqueness
  reply_data[12] = FIRMWARE_VER_LEVEL;  // New field

  return 13;  // reply length
}

uint8_t MyMesh::handleAnonRegionsReq(const mesh::Identity& sender, uint32_t sender_timestamp, const uint8_t* data) {
  if (anon_limiter.allow(rtc_clock.getCurrentTime())) {
    // request data has: {reply-path-len}{reply-path}
    reply_path_len = *data++;
    if (!mesh::Packet::isValidPathLen(reply_path_len)) return 0;  // reject - bad encoding

    mesh::Packet::writePath(reply_path, data, reply_path_len);
    // data += (uint8_t)reply_path_len * reply_path_hash_size;

    memcpy(reply_data, &sender_timestamp, 4);   // prefix with sender_timestamp, like a tag
    uint32_t now = getRTCClock()->getCurrentTime();
    memcpy(&reply_data[4], &now, 4);     // include our clock (for easy clock sync, and packet hash uniqueness)

    return 8 + region_map.exportNamesTo((char *) &reply_data[8], sizeof(reply_data) - 12, REGION_DENY_FLOOD);   // reply length
  }
  return 0;
}

uint8_t MyMesh::handleAnonOwnerReq(const mesh::Identity& sender, uint32_t sender_timestamp, const uint8_t* data) {
  if (anon_limiter.allow(rtc_clock.getCurrentTime())) {
    // request data has: {reply-path-len}{reply-path}
    reply_path_len = *data++;
    if (!mesh::Packet::isValidPathLen(reply_path_len)) return 0;  // reject - bad encoding

    mesh::Packet::writePath(reply_path, data, reply_path_len);
    // data += (uint8_t)reply_path_len * reply_path_hash_size;

    memcpy(reply_data, &sender_timestamp, 4);   // prefix with sender_timestamp, like a tag
    uint32_t now = getRTCClock()->getCurrentTime();
    memcpy(&reply_data[4], &now, 4);     // include our clock (for easy clock sync, and packet hash uniqueness)
    sprintf((char *) &reply_data[8], "%s\n%s", _prefs.node_name, _prefs.owner_info);

    return 8 + strlen((char *) &reply_data[8]);   // reply length
  }
  return 0;
}

uint8_t MyMesh::handleAnonClockReq(const mesh::Identity& sender, uint32_t sender_timestamp, const uint8_t* data) {
  if (anon_limiter.allow(rtc_clock.getCurrentTime())) {
    // request data has: {reply-path-len}{reply-path}
    reply_path_len = *data++;
    if (!mesh::Packet::isValidPathLen(reply_path_len)) return 0;  // reject - bad encoding

    mesh::Packet::writePath(reply_path, data, reply_path_len);
    // data += (uint8_t)reply_path_len * reply_path_hash_size;

    memcpy(reply_data, &sender_timestamp, 4);   // prefix with sender_timestamp, like a tag
    uint32_t now = getRTCClock()->getCurrentTime();
    memcpy(&reply_data[4], &now, 4);     // include our clock (for easy clock sync, and packet hash uniqueness)
    reply_data[8] = 0;  // features
#ifdef WITH_RS232_BRIDGE
    reply_data[8] |= 0x01;  // is bridge, type UART
#elif WITH_ESPNOW_BRIDGE
    reply_data[8] |= 0x03;  // is bridge, type ESP-NOW
#endif
    if (_prefs.disable_fwd) {   // is this repeater currently disabled
      reply_data[8] |= 0x80;  // is disabled
    }
    // TODO:  add some kind of moving-window utilisation metric, so can query 'how busy' is this repeater
    return 9;   // reply length
  }
  return 0;
}

/* --------------------- Cayenne LPP helpers ----------------------------*/

static float findTelemValue(const uint8_t* buf, uint8_t size, uint8_t channel, uint8_t type, float def_value) {
  uint8_t i = 0;

  while (i + 2 < size) {
    // Get channel #
    uint8_t ch = buf[i++];
    // Get data type
    uint8_t t = buf[i++];
    uint8_t sz = LPPData::getDataSize(t);

    if (ch == channel && t == type) {
      return LPPData::getFloat(&buf[i], sz, LPPData::getMultiplier(t), LPPData::isSigned(t));
    }
    i += sz;  // skip
  }
  return def_value;   // not found
}

/* ------------------ end Cayenne LPP helpers ----------------------*/

bool MyMesh::telemHasChanged(ClientInfo* c) {
  auto buf = telemetry.getBuffer();
  uint8_t size = telemetry.getSize();
  uint8_t i = 0;
  bool changed = false;

  while (i + 2 < c->extra.sensor.min_deltas_len) {
    uint8_t ch = c->extra.sensor.min_deltas[i];    // Get channel #
    uint8_t t = c->extra.sensor.min_deltas[i + 1];     // Get data type
    uint8_t sz = LPPData::getDataSize(t);

    float min_delta = LPPData::getFloat(&c->extra.sensor.min_deltas[i + 2], sz, LPPData::getMultiplier(t), LPPData::isSigned(t));
    float pv = LPPData::getFloat(&c->extra.sensor.prev_telem[i + 2], sz, LPPData::getMultiplier(t), LPPData::isSigned(t));

    float v = findTelemValue(buf, size, ch, t, 0.0f);
    if (abs(v - pv) > min_delta) changed = true;   // Yes, has changed

    i += 2 + sz;  // skip
  }
  if (changed) {
    // take snapshot of all _monitored_ telem values, for next cycle
    i = 0;
    while (i + 2 < c->extra.sensor.min_deltas_len) {
      uint8_t ch = c->extra.sensor.min_deltas[i];    // Get channel #
      uint8_t t = c->extra.sensor.min_deltas[i + 1];     // Get data type
      uint8_t sz = LPPData::getDataSize(t);

      c->extra.sensor.prev_telem[i] = ch;
      c->extra.sensor.prev_telem[i + 1] = t;

      float v = findTelemValue(buf, size, ch, t, 0.0f);
      LPPData::putFloat(&c->extra.sensor.prev_telem[i + 2], v, sz, LPPData::getMultiplier(t), LPPData::isSigned(t));

      i += 2 + sz;  // skip
    }
  }
  return changed;
}

int MyMesh::handleRequest(ClientInfo *sender, uint32_t sender_timestamp, uint8_t *payload, size_t payload_len) {
  // uint32_t now = getRTCClock()->getCurrentTimeUnique();
  // memcpy(reply_data, &now, 4);   // response packets always prefixed with timestamp
  memcpy(reply_data, &sender_timestamp, 4); // reflect sender_timestamp back in response packet (kind of like a 'tag')

  if (payload[0] == REQ_TYPE_GET_STATUS) {  // guests can also access this now
    RepeaterStats stats;
    stats.batt_milli_volts = board.getBattMilliVolts();
    stats.curr_tx_queue_len = _mgr->getOutboundTotal();
    stats.noise_floor = (int16_t)_radio->getNoiseFloor();
    stats.last_rssi = (int16_t)radio_driver.getLastRSSI();
    stats.n_packets_recv = radio_driver.getPacketsRecv();
    stats.n_packets_sent = radio_driver.getPacketsSent();
    stats.total_air_time_secs = getTotalAirTime() / 1000;
    stats.total_up_time_secs = uptime_millis / 1000;
    stats.n_sent_flood = getNumSentFlood();
    stats.n_sent_direct = getNumSentDirect();
    stats.n_recv_flood = getNumRecvFlood();
    stats.n_recv_direct = getNumRecvDirect();
    stats.err_events = _err_flags;
#ifdef NRF52_PLATFORM
    // add error flag for watchdog reset on nrf52 boards
    if(board.getResetReason() & POWER_RESETREAS_DOG_Msk){
      stats.err_events |= ERR_EVENT_WATCHDOG_RESET;
    }
#endif
    stats.last_snr = (int16_t)(radio_driver.getLastSNR() * 4);
    stats.n_direct_dups = std::min<uint32_t>(((SimpleMeshTables *)getTables())->getNumDirectDups(), 0xFFFF);
    stats.n_flood_dups = std::min<uint32_t>(((SimpleMeshTables *)getTables())->getNumFloodDups(), 0xFFFF);
    stats.total_rx_air_time_secs = getReceiveAirTime() / 1000;
    stats.n_recv_errors = radio_driver.getPacketsRecvErrors();
    memcpy(&reply_data[4], &stats, sizeof(stats));

    return 4 + sizeof(stats); //  reply_len
  }
  if (payload[0] == REQ_TYPE_GET_TELEMETRY_DATA) {
    uint8_t perm_mask = ~(payload[1]); // NEW: first reserved byte (of 4), is now inverse mask to apply to permissions

    telemetry.reset();
    telemetry.addVoltage(TELEM_CHANNEL_SELF, (float)board.getBattMilliVolts() / 1000.0f);

    // query other sensors -- target specific
    if ((sender->permissions & PERM_ACL_ROLE_MASK) == PERM_ACL_GUEST) {
      perm_mask = 0x00;  // just base telemetry allowed
    }
    sensors.querySensors(perm_mask, telemetry);

	// This default temperature will be overridden by external sensors (if any)
    float temperature = board.getMCUTemperature();
    if(!isnan(temperature)) { // Supported boards with built-in temperature sensor. ESP32-C3 may return NAN
      telemetry.addTemperature(TELEM_CHANNEL_SELF, temperature); // Built-in MCU Temperature
    }

    uint8_t tlen = telemetry.getSize();
    memcpy(&reply_data[4], telemetry.getBuffer(), tlen);
    return 4 + tlen; // reply_len
  }
  if (payload[0] == REQ_TYPE_GET_ACCESS_LIST && sender->isAdmin()) {
    uint8_t res1 = payload[1];   // reserved for future  (extra query params)
    uint8_t res2 = payload[2];
    if (res1 == 0 && res2 == 0) {
      uint8_t ofs = 4;
      for (int i = 0; i < acl.getNumClients() && ofs + 7 <= sizeof(reply_data) - 4; i++) {
        auto c = acl.getClientByIdx(i);
        if (c->permissions == 0) continue;  // skip deleted entries
        memcpy(&reply_data[ofs], c->id.pub_key, 6); ofs += 6;  // just 6-byte pub_key prefix
        reply_data[ofs++] = c->permissions;
      }
      return ofs;
    }
  }
  if (payload[0] == REQ_TYPE_GET_NEIGHBOURS) {
    uint8_t request_version = payload[1];
    if (request_version == 0) {

      // reply data offset (after response sender_timestamp/tag)
      int reply_offset = 4;

      // get request params
      uint8_t count = payload[2]; // how many neighbours to fetch (0-255)
      uint16_t offset;
      memcpy(&offset, &payload[3], 2); // offset from start of neighbours list (0-65535)
      uint8_t order_by = payload[5]; // how to order neighbours. 0=newest_to_oldest, 1=oldest_to_newest, 2=strongest_to_weakest, 3=weakest_to_strongest
      uint8_t pubkey_prefix_length = payload[6]; // how many bytes of neighbour pub key we want
      // we also send a 4 byte random blob in payload[7...10] to help packet uniqueness

      MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS count=%d, offset=%d, order_by=%d, pubkey_prefix_length=%d", count, offset, order_by, pubkey_prefix_length);

      // clamp pub key prefix length to max pub key length
      if(pubkey_prefix_length > PUB_KEY_SIZE){
        pubkey_prefix_length = PUB_KEY_SIZE;
        MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS invalid pubkey_prefix_length=%d clamping to %d", pubkey_prefix_length, PUB_KEY_SIZE);
      }

      // create copy of neighbours list, skipping empty entries so we can sort it separately from main list
      int16_t neighbours_count = 0;
#if MAX_NEIGHBOURS
      NeighbourInfo* sorted_neighbours[MAX_NEIGHBOURS];
      for (int i = 0; i < MAX_NEIGHBOURS; i++) {
        auto neighbour = &neighbours[i];
        if (neighbour->heard_timestamp > 0) {
          sorted_neighbours[neighbours_count] = neighbour;
          neighbours_count++;
        }
      }

      // sort neighbours based on order
      if (order_by == 0) {
        // sort by newest to oldest
        MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS sorting newest to oldest");
        std::sort(sorted_neighbours, sorted_neighbours + neighbours_count, [](const NeighbourInfo* a, const NeighbourInfo* b) {
          return a->heard_timestamp > b->heard_timestamp; // desc
        });
      } else if (order_by == 1) {
        // sort by oldest to newest
        MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS sorting oldest to newest");
        std::sort(sorted_neighbours, sorted_neighbours + neighbours_count, [](const NeighbourInfo* a, const NeighbourInfo* b) {
          return a->heard_timestamp < b->heard_timestamp; // asc
        });
      } else if (order_by == 2) {
        // sort by strongest to weakest
        MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS sorting strongest to weakest");
        std::sort(sorted_neighbours, sorted_neighbours + neighbours_count, [](const NeighbourInfo* a, const NeighbourInfo* b) {
          return a->snr > b->snr; // desc
        });
      } else if (order_by == 3) {
        // sort by weakest to strongest
        MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS sorting weakest to strongest");
        std::sort(sorted_neighbours, sorted_neighbours + neighbours_count, [](const NeighbourInfo* a, const NeighbourInfo* b) {
          return a->snr < b->snr; // asc
        });
      }
#endif

      // build results buffer
      int results_count = 0;
      int results_offset = 0;
      uint8_t results_buffer[130];
      for(int index = 0; index < count && index + offset < neighbours_count; index++){

        // stop if we can't fit another entry in results
        int entry_size = pubkey_prefix_length + 4 + 1;
        if(results_offset + entry_size > sizeof(results_buffer)){
          MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS no more entries can fit in results buffer");
          break;
        }

#if MAX_NEIGHBOURS
        // add next neighbour to results
        auto neighbour = sorted_neighbours[index + offset];
        uint32_t heard_seconds_ago = getRTCClock()->getCurrentTime() - neighbour->heard_timestamp;
        memcpy(&results_buffer[results_offset], neighbour->id.pub_key, pubkey_prefix_length); results_offset += pubkey_prefix_length;
        memcpy(&results_buffer[results_offset], &heard_seconds_ago, 4); results_offset += 4;
        memcpy(&results_buffer[results_offset], &neighbour->snr, 1); results_offset += 1;
        results_count++;
#endif

      }

      // build reply
      MESH_DEBUG_PRINTLN("REQ_TYPE_GET_NEIGHBOURS neighbours_count=%d results_count=%d", neighbours_count, results_count);
      memcpy(&reply_data[reply_offset], &neighbours_count, 2); reply_offset += 2;
      memcpy(&reply_data[reply_offset], &results_count, 2); reply_offset += 2;
      memcpy(&reply_data[reply_offset], &results_buffer, results_offset); reply_offset += results_offset;

      return reply_offset;
    }
  } else if (payload[0] == REQ_TYPE_GET_OWNER_INFO) {
    sprintf((char *) &reply_data[4], "%s\n%s\n%s", FIRMWARE_VERSION, _prefs.node_name, _prefs.owner_info);
    return 4 + strlen((char *) &reply_data[4]);
  } else if (payload[0] == REQ_TYPE_OTA_BINARY) {
    // Platform-neutral: the board decides whether mesh OTA is supported
    // (RP2040 and ESP32 boards implement it; others reply 'unsupported'
    // instead of staying silent, which the web client reports clearly).
    // (sender is never NULL here: onPeerDataRecv() only passes known clients)
    if (!sender->isAdmin()) {
      strcpy((char*)&reply_data[4], "Err - admin required");
      return 4 + strlen((char*)&reply_data[4]);
    }
    if (payload_len < 2) {
      noteOtaTraffic();
      strcpy((char*)&reply_data[4], "Err - bad OTA req");
      return 4 + strlen((char*)&reply_data[4]);
    }

    uint8_t opcode = payload[1];
    const uint8_t *req_payload = payload_len > 2 ? &payload[2] : NULL;
    size_t req_len = payload_len > 2 ? payload_len - 2 : 0;

    // The session belongs to the admin that opened it: a second admin could
    // otherwise abort it, restart it or mix its own chunks in. STATUS only reads.
    if (opcode != OTA_BIN_OP_STATUS && isOtaBusyFor(sender)) {
      // Like every binary WRITE, a foreign one gets no reply: answering each
      // chunk of a stream would transmit over the owner's transfer.
      if (opcode == OTA_BIN_OP_WRITE) return 0;
      strcpy((char*)&reply_data[4], OTA_BUSY_REPLY);
      return 4 + strlen((char*)&reply_data[4]);
    }
    noteOtaTraffic();

    char ota_reply[160];
    ota_reply[0] = 0;
    if (!board.handleOTABinaryCommand(opcode, req_payload, req_len, ota_reply)) {
      strcpy(ota_reply, "Err - OTA unsupported");
    }

    if (opcode == OTA_BIN_OP_START && memcmp(ota_reply, "OK", 2) == 0) {
      noteOtaSessionOpened(sender, sender_timestamp);
    }

    size_t ota_reply_len = strlen(ota_reply);
    if (ota_reply_len == 0) {
      // No reply for write chunks. NOTE: returning 0 also makes the caller skip
      // its last_req_timestamp update, so the anti-replay floor does not advance
      // on a WRITE. That is deliberate, not an oversight: chunks of one burst can
      // arrive out of timestamp order (retransmits, repair passes), and the
      // strict '>' check would then drop the late ones. A replayed WRITE needs an
      // open session, which START/BEGIN (both replied, hence both checked) will
      // not give a replayed packet; injected into the owner's live session it can
      // at worst spoil an image that the MD5 check at END then refuses.
      return 0;
    }
    if (ota_reply_len > MAX_PACKET_PAYLOAD - 4) {
      ota_reply_len = MAX_PACKET_PAYLOAD - 4;
    }
    memcpy(&reply_data[4], ota_reply, ota_reply_len);
    return 4 + ota_reply_len;
  }

  return payload_len > 0 ? handleRequest(sender, sender_timestamp, payload[0], &payload[1], payload_len - 1) : 0;
}

int MyMesh::handleRequest(ClientInfo *from, uint32_t sender_timestamp, uint8_t req_type, uint8_t *payload, size_t payload_len) {
  uint8_t perms = from->isAdmin() ? 0xFF : from->permissions;

  if (req_type == REQ_TYPE_SUBSCRIBE && payload_len >= 8 && (perms & PERM_ACL_ROLE_MASK) >= PERM_ACL_READ_ONLY) {
    memcpy(&from->extra.sensor.push_tag, &payload[0], 4);
    uint16_t timeout_secs;
    memcpy(&timeout_secs, &payload[4], 2);
    uint8_t  reserved = payload[6];
    uint8_t  min_deltas_len = payload[7];
    RegionEntry* r;
    if (recv_pkt_region && !recv_pkt_region->isWildcard()) {   // use request scope
      r = recv_pkt_region;
    } else {   // use default scope
      r = region_map.getDefaultRegion();
    }
    uint8_t reply_len;
    if (r && min_deltas_len >= 3 && min_deltas_len <= sizeof(from->extra.sensor.min_deltas)) {
      if (timeout_secs > TELEM_SUBSCRIBE_MAX_SECS) timeout_secs = TELEM_SUBSCRIBE_MAX_SECS;  // impose max
      from->extra.sensor.scope_region_id = r->id;
      from->extra.sensor.expiry_timestamp = getRTCClock()->getCurrentTime() + timeout_secs;
      from->extra.sensor.min_deltas_len = min_deltas_len;
      memcpy(from->extra.sensor.min_deltas, &payload[8], min_deltas_len);
      // reply with actual expiry seconds (we could modify/impose restriction)
      memcpy(&reply_data[4], &timeout_secs, 2);
      memset(&reply_data[6], 0, 2);  // reserved
      strcpy((char *)&reply_data[8], r ? r->name : "");  // reply with name of scope that will be used
      reply_len = 8 + strlen((char *)&reply_data[8]);
    } else {
      memset(&reply_data[4], 0, 4);  // expiry secs (0 for error)
      reply_len = 8;
    }
    return reply_len;
  }
  if (req_type == REQ_TYPE_UNSUBSCRIBE && (perms & PERM_ACL_ROLE_MASK) >= PERM_ACL_READ_ONLY) {
    from->extra.sensor.scope_region_id = 0;
    from->extra.sensor.push_tag = 0;
    from->extra.sensor.expiry_timestamp = 0;
    from->extra.sensor.min_deltas_len = 0;
    // REVISIT: maybe return some stats, eg total number of telemetry pushes since SUBSCRIBE?
    memset(&reply_data[4], 0, 8);  // success
    getRNG()->random(&reply_data[12], 2);   // just some entropy for better packet-hash uniqueness
    return 12 + 2;
  }
  return 0; // unknown command
}

mesh::Packet *MyMesh::createSelfAdvert() {
  uint8_t app_data[MAX_ADVERT_DATA_SIZE];
  uint8_t app_data_len = _cli.buildAdvertData(ADV_TYPE_REPEATER, app_data);

  return createAdvert(self_id, app_data, app_data_len);
}

// ---- RX power saving (duty-cycled receive) ----
//
// The setting lives in its own small file so the NodePrefs formats stay as they are.
// No file means the user never touched it: the build default (RXPS_DEFAULT_ENABLED,
// MLK_RP2040_LOWPOWER) is then applied by the radio driver for whatever SF/BW is set.
// The first `set rxps ...` - `off` included - creates the file and takes over for good.

#define RXPS_PREFS_FILE     "/rxps"
#define RXPS_PREFS_MAGIC    0x52   // 'R'
#define RXPS_PREFS_VERSION  1
#define RXPS_PREFS_SIZE     13     // magic, version, enabled, level, preamble, rx_us, sleep_us

// The radio as an RXPS control, or NULL for a driver that has none (ESP-NOW).
static RxPowerSavingControl* rxPowerSavingControlOf(RxPowerSavingControl* control) { return control; }
static RxPowerSavingControl* rxPowerSavingControlOf(...) { return NULL; }

void MyMesh::loadRxPowerSaving() {
  _rx_ps = RxPowerSavingConfig();
  _rx_ps.enabled = RX_POWERSAVING_BUILD_DEFAULT;   // what `get rxps` reports until a choice is saved
  _rx_ps_user_set = false;

  if (!_fs->exists(RXPS_PREFS_FILE)) return;
#if defined(RP2040_PLATFORM)
  File file = _fs->open(RXPS_PREFS_FILE, "r");
#else
  File file = _fs->open(RXPS_PREFS_FILE);
#endif
  if (!file) return;

  uint8_t buf[RXPS_PREFS_SIZE];
  bool ok = file.read(buf, sizeof(buf)) == (int)sizeof(buf) &&
            buf[0] == RXPS_PREFS_MAGIC && buf[1] == RXPS_PREFS_VERSION;
  file.close();
  if (!ok) return;   // unreadable: behave as if nothing had been saved

  _rx_ps.enabled = buf[2];
  _rx_ps.level = buf[3];
  _rx_ps.preamble = buf[4];
  memcpy(&_rx_ps.rx_us, &buf[5], 4);
  memcpy(&_rx_ps.sleep_us, &buf[9], 4);
  _rx_ps_user_set = true;

  // The radio keeps the choice and fits it to the SF/BW of every setParams() from here on.
  RxPowerSavingControl* control = rxPowerSavingControlOf(&radio_driver);
  if (control) control->setRxPowerSavingConfig(_rx_ps);
}

bool MyMesh::saveRxPowerSaving() {
  uint8_t buf[RXPS_PREFS_SIZE];
  buf[0] = RXPS_PREFS_MAGIC;
  buf[1] = RXPS_PREFS_VERSION;
  buf[2] = _rx_ps.enabled;
  buf[3] = _rx_ps.level;
  buf[4] = _rx_ps.preamble;
  memcpy(&buf[5], &_rx_ps.rx_us, 4);
  memcpy(&buf[9], &_rx_ps.sleep_us, 4);

#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  _fs->remove(RXPS_PREFS_FILE);
  File file = _fs->open(RXPS_PREFS_FILE, FILE_O_WRITE);
#elif defined(RP2040_PLATFORM)
  File file = _fs->open(RXPS_PREFS_FILE, "w");
#else
  File file = _fs->open(RXPS_PREFS_FILE, "w", true);
#endif
  if (!file) return false;
  bool ok = file.write(buf, sizeof(buf)) == sizeof(buf);
  file.close();
  return ok;
}

// `get rxps` / `set rxps ...`. The geometry is a function of the SF/BW the radio runs
// right now, which under `tempradio` is not the one in _prefs: ask the radio.
void MyMesh::handleRxPowerSavingCommand(const char* command, char* reply, size_t reply_size) {
  RxPowerSavingControl* control = rxPowerSavingControlOf(&radio_driver);
  uint8_t sf = _prefs.sf;
  float bw = _prefs.bw;
  if (control) control->getRxPowerSavingRadioParams(&sf, &bw);

  if (strcmp(command, "get rxps") == 0) {
    // Report the periods as fitted to this SF/BW, but the user's on/off as chosen: a level
    // that cannot duty-cycle here shows as desired=on, effective=continuous.
    RxPowerSavingConfig cfg = _rx_ps;
    normalizeRxPowerSavingConfig(&cfg, sf, bw, rxPowerSavingCaptureCost(control),
                                 rxPowerSavingTransition(control));
    cfg.enabled = _rx_ps.enabled;
    RXPowerSavingCLI::get(&cfg, control, sf, bw, reply, reply_size);
  } else if (RXPowerSavingCLI::set(command + 9, sf, bw, &_rx_ps, control, reply, reply_size)) {
    _rx_ps_user_set = true;   // from now on the build default no longer applies
    if (control) control->setRxPowerSavingConfig(_rx_ps);
    if (!saveRxPowerSaving()) {
      snprintf(reply, reply_size, "ERROR: applied, but not saved");
    }
  }
}

File MyMesh::openAppend(const char *fname) {
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  return _fs->open(fname, FILE_O_WRITE);
#elif defined(RP2040_PLATFORM)
  return _fs->open(fname, "a");
#else
  return _fs->open(fname, "a", true);
#endif
}

static uint8_t max_loop_minimal[] =  { 0, /* 1-byte */  4, /* 2-byte */  2, /* 3-byte */  1 };
static uint8_t max_loop_moderate[] = { 0, /* 1-byte */  2, /* 2-byte */  1, /* 3-byte */  1 };
static uint8_t max_loop_strict[] =   { 0, /* 1-byte */  1, /* 2-byte */  1, /* 3-byte */  1 };

bool MyMesh::isLooped(const mesh::Packet* packet, const uint8_t max_counters[]) {
  uint8_t hash_size = packet->getPathHashSize();
  uint8_t hash_count = packet->getPathHashCount();
  uint8_t n = 0;
  const uint8_t* path = packet->path;
  while (hash_count > 0) {      // count how many times this node is already in the path
    if (self_id.isHashMatch(path, hash_size)) n++;
    hash_count--;
    path += hash_size;
  }
  return n >= max_counters[hash_size];
}

void MyMesh::sendFloodReply(mesh::Packet* packet, unsigned long delay_millis, uint8_t path_hash_size) {
  sendFloodReplyFor(recv_pkt_region, packet, delay_millis, path_hash_size);
}

// Same, for a deferred reply: by then recv_pkt_region belongs to some later packet, so
// the caller passes the Region its request matched (NULL = direct or unknown scope).
void MyMesh::sendFloodReplyFor(const RegionEntry* req_region, mesh::Packet* packet, unsigned long delay_millis, uint8_t path_hash_size) {
  TransportKey req_scope;
  bool is_wildcard = req_region != NULL && req_region->isWildcard();
  bool req_scope_known = req_region != NULL && !is_wildcard
                      && region_map.getTransportKeysFor(*req_region, &req_scope, 1) > 0;

  switch (mesh::chooseReplyScope(req_scope_known, is_wildcard, !default_scope.isNull())) {
    case mesh::REPLY_SCOPE_REQUEST:
      sendFloodScoped(req_scope, packet, delay_millis, path_hash_size);   // reply with same scope as request
      break;
    case mesh::REPLY_SCOPE_DEFAULT:
      // requester's scope is unknown: DIRECT request (no transport codes), or code matched no Region.
      // un-scoped would be dropped at hop 0 by repeaters running flood.max.unscoped=0
      sendFloodScoped(default_scope, packet, delay_millis, path_hash_size);
      break;
    case mesh::REPLY_SCOPE_NONE:
      sendFlood(packet, delay_millis, path_hash_size);  // send un-scoped
      break;
  }
}

bool MyMesh::allowPacketForward(const mesh::Packet *packet) {
  if (_prefs.disable_fwd) return false;
  if (packet->isRouteFlood()
      && mesh::isFloodHopLimitExceeded(packet, _prefs.flood_max, _prefs.flood_max_unscoped, _prefs.flood_max_advert)) {
    return false;
  }
  if (packet->isRouteFlood() && recv_pkt_region == NULL) {
    MESH_DEBUG_PRINTLN("allowPacketForward: unknown transport code, or wildcard not allowed for FLOOD packet");
    return false;
  }
  if (packet->isRouteFlood() && _prefs.loop_detect != LOOP_DETECT_OFF) {
    const uint8_t* maximums;
    if (_prefs.loop_detect == LOOP_DETECT_MINIMAL) {
      maximums = max_loop_minimal;
    } else if (_prefs.loop_detect == LOOP_DETECT_MODERATE) {
      maximums = max_loop_moderate;
    } else {
      maximums = max_loop_strict;
    }
    if (isLooped(packet, maximums)) {
      MESH_DEBUG_PRINTLN("allowPacketForward: FLOOD packet loop detected!");
      return false;
    }
  }
  return true;
}

const char *MyMesh::getLogDateTime() {
  static char tmp[32];
  uint32_t now = getRTCClock()->getCurrentTime();
  DateTime dt = DateTime(now);
  sprintf(tmp, "%02d:%02d:%02d - %d/%d/%d U", dt.hour(), dt.minute(), dt.second(), dt.day(), dt.month(),
          dt.year());
  return tmp;
}

void MyMesh::logRxRaw(float snr, float rssi, const uint8_t raw[], int len) {
#if MESH_PACKET_LOGGING
  Serial.print(getLogDateTime());
  Serial.print(" RAW: ");
  mesh::Utils::printHex(Serial, raw, len);
  Serial.println();
#endif
}

void MyMesh::logRx(mesh::Packet *pkt, int len, float score) {
#ifdef WITH_BRIDGE
  if (_prefs.bridge_pkt_src == 1) {
    bridge.sendPacket(pkt);
  }
#endif

  if (_logging) {
    File f = openAppend(PACKET_LOG_FILE);
    if (f) {
      f.print(getLogDateTime());
      f.printf(": RX, len=%d (type=%d, route=%s, payload_len=%d) SNR=%d RSSI=%d score=%d", len,
               pkt->getPayloadType(), pkt->isRouteDirect() ? "D" : "F", pkt->payload_len,
               (int)_radio->getLastSNR(), (int)_radio->getLastRSSI(), (int)(score * 1000));

      if (pkt->getPayloadType() == PAYLOAD_TYPE_PATH || pkt->getPayloadType() == PAYLOAD_TYPE_REQ ||
          pkt->getPayloadType() == PAYLOAD_TYPE_RESPONSE || pkt->getPayloadType() == PAYLOAD_TYPE_TXT_MSG) {
        f.printf(" [%02X -> %02X]\n", (uint32_t)pkt->payload[1], (uint32_t)pkt->payload[0]);
      } else {
        f.printf("\n");
      }
      f.close();
    }
  }
}

void MyMesh::logTx(mesh::Packet *pkt, int len) {
  markFloodSent(pkt);
  noteTraceTx(pkt, true);
#ifdef WITH_BRIDGE
  if (_prefs.bridge_pkt_src == 0) {
    bridge.sendPacket(pkt);
  }
#endif

  if (_logging) {
    File f = openAppend(PACKET_LOG_FILE);
    if (f) {
      f.print(getLogDateTime());
      f.printf(": TX, len=%d (type=%d, route=%s, payload_len=%d)", len, pkt->getPayloadType(),
               pkt->isRouteDirect() ? "D" : "F", pkt->payload_len);

      if (pkt->getPayloadType() == PAYLOAD_TYPE_PATH || pkt->getPayloadType() == PAYLOAD_TYPE_REQ ||
          pkt->getPayloadType() == PAYLOAD_TYPE_RESPONSE || pkt->getPayloadType() == PAYLOAD_TYPE_TXT_MSG) {
        f.printf(" [%02X -> %02X]\n", (uint32_t)pkt->payload[1], (uint32_t)pkt->payload[0]);
      } else {
        f.printf("\n");
      }
      f.close();
    }
  }
}

void MyMesh::logTxFail(mesh::Packet *pkt, int len) {
  noteTraceTx(pkt, false);

  if (_logging) {
    File f = openAppend(PACKET_LOG_FILE);
    if (f) {
      f.print(getLogDateTime());
      f.printf(": TX FAIL!, len=%d (type=%d, route=%s, payload_len=%d)\n", len, pkt->getPayloadType(),
               pkt->isRouteDirect() ? "D" : "F", pkt->payload_len);
      f.close();
    }
  }
}

int MyMesh::calcRxDelay(float score, uint32_t air_time) const {
  if (_prefs.rx_delay_base <= 0.0f) return 0;
  return (int)((pow(_prefs.rx_delay_base, 0.85f - score) - 1.0) * air_time);
}

uint32_t MyMesh::getRetransmitDelay(const mesh::Packet *packet) {
  uint32_t t = (_radio->getEstAirtimeFor(packet->getPathByteLen() + packet->payload_len + 2) * _prefs.tx_delay_factor);
  return getRNG()->nextInt(0, 5*t + 1);
}
uint32_t MyMesh::getDirectRetransmitDelay(const mesh::Packet *packet) {
  uint32_t t = (_radio->getEstAirtimeFor(packet->getPathByteLen() + packet->payload_len + 2) * _prefs.direct_tx_delay_factor);
  return getRNG()->nextInt(0, 5*t + 1);
}

mesh::DispatcherAction MyMesh::onRecvPacket(mesh::Packet* pkt) {
  if (pkt->getRouteType() == ROUTE_TYPE_TRANSPORT_FLOOD) {
    recv_pkt_region = region_map.findMatch(pkt, REGION_DENY_FLOOD);
  } else if (pkt->getRouteType() == ROUTE_TYPE_FLOOD) {
    if (region_map.getWildcard().flags & REGION_DENY_FLOOD) {
      recv_pkt_region = NULL;
    } else {
      recv_pkt_region =  &region_map.getWildcard();
    }
  } else {
    recv_pkt_region = NULL;
  }
  mesh::DispatcherAction action = Mesh::onRecvPacket(pkt);

#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  if (pkt->isRouteFlood()) {
    if (action > ACTION_MANUAL_HOLD) {
      trackFloodForward(pkt, action);   // first sight: we are relaying it
    } else {
      markFloodHeard(pkt);              // a copy of something already handled
    }
  }
#endif

  return action;
}

void MyMesh::onAnonDataRecv(mesh::Packet *packet, const uint8_t *secret, const mesh::Identity &sender,
                            uint8_t *data, size_t len) {
  if (packet->getPayloadType() == PAYLOAD_TYPE_ANON_REQ) { // received an initial request by a possible admin
                                                           // client (unknown at this stage)
    uint32_t timestamp;
    memcpy(&timestamp, data, 4);

    data[len] = 0;  // ensure null terminator
    uint8_t reply_len;

    reply_path_len = 0xFF;
    if (data[4] == 0 || data[4] >= ' ') {   // is password, ie. a login request
      reply_len = handleLoginReq(sender, secret, timestamp, &data[4], packet->isRouteFlood());
    } else if (data[4] == ANON_REQ_TYPE_REGIONS && packet->isRouteDirect()) {
      reply_len = handleAnonRegionsReq(sender, timestamp, &data[5]);
    } else if (data[4] == ANON_REQ_TYPE_OWNER && packet->isRouteDirect()) {
      reply_len = handleAnonOwnerReq(sender, timestamp, &data[5]);
    } else if (data[4] == ANON_REQ_TYPE_BASIC && packet->isRouteDirect()) {
      reply_len = handleAnonClockReq(sender, timestamp, &data[5]);
    } else {
      reply_len = 0;  // unknown/invalid request type
    }

    if (reply_len == 0) return;   // invalid request

    // a DIRECT login can reply via the stored out_path, as onPeerDataRecv() does for REQ
    ClientInfo* client = acl.getClient(sender.pub_key, PUB_KEY_SIZE);
    bool have_out_path = client != NULL && client->out_path_len != OUT_PATH_UNKNOWN;

    auto route = mesh::chooseReplyRoute(packet->isRouteFlood(), reply_path_len != 0xFF, have_out_path);

    if (route == mesh::REPLY_ROUTE_PATH_RETURN) {
      // let this sender know path TO here, so they can use sendDirect(), and ALSO encode the response
      mesh::Packet* path = createPathReturn(sender, secret, packet->path, packet->path_len,
                                            PAYLOAD_TYPE_RESPONSE, reply_data, reply_len);
      if (path) sendFloodReply(path, SERVER_RESPONSE_DELAY, packet->getPathHashSize());
      return;
    }

    mesh::Packet* reply = createDatagram(PAYLOAD_TYPE_RESPONSE, sender, secret, reply_data, reply_len);
    if (reply == NULL) return;

    if (route == mesh::REPLY_ROUTE_DIRECT_SUPPLIED) {
      sendDirect(reply, reply_path, reply_path_len, SERVER_RESPONSE_DELAY);
    } else if (route == mesh::REPLY_ROUTE_DIRECT_OUT_PATH) {
      sendDirect(reply, client->out_path, client->out_path_len, SERVER_RESPONSE_DELAY);
    } else {
      sendFloodReply(reply, SERVER_RESPONSE_DELAY, packet->getPathHashSize());
    }
  }
}

int MyMesh::searchPeersByHash(const uint8_t *hash) {
  int n = 0;
  bool tracing = pending_trace.session_active && pending_trace.phase == TRACE_PHASE_PROBE;
  bool target_is_in_acl = false;
  for (int i = 0; i < acl.getNumClients(); i++) {
    if (tracing && acl.getClientByIdx(i)->id.matches(pending_trace.target)) {
      target_is_in_acl = true;
    }
    if (acl.getClientByIdx(i)->id.isHashMatch(hash) && n < MAX_CLIENTS) {
      matching_peer_indexes[n++] = i; // store the INDEXES of matching contacts (for subsequent 'peer' methods)
    }
  }

  // While probing, the trace target is a peer even when it is not in the ACL: its full
  // public key is enough to derive the ECDH secret, without adding (or evicting) an ACL
  // entry. The target independently applies its own ACL/guest login policy.
  if (tracing && !target_is_in_acl && pending_trace.target.isHashMatch(hash) && n < MAX_CLIENTS + 1) {
    matching_peer_indexes[n++] = TRACE_TRANSIENT_PEER_INDEX;
  }
  return n;
}

void MyMesh::getPeerSharedSecret(uint8_t *dest_secret, int peer_idx) {
  int i = matching_peer_indexes[peer_idx];
  if (i == TRACE_TRANSIENT_PEER_INDEX && pending_trace.session_active
      && pending_trace.phase == TRACE_PHASE_PROBE) {
    memcpy(dest_secret, pending_trace.target_secret, PUB_KEY_SIZE);
  } else if (i >= 0 && i < acl.getNumClients()) {
    // lookup pre-calculated shared_secret
    memcpy(dest_secret, acl.getClientByIdx(i)->shared_secret, PUB_KEY_SIZE);
  } else {
    memset(dest_secret, 0, PUB_KEY_SIZE);
    MESH_DEBUG_PRINTLN("getPeerSharedSecret: Invalid peer idx: %d", i);
  }
}

void MyMesh::onTraceRecv(mesh::Packet* packet, uint32_t tag, uint32_t auth_code, uint8_t flags,
                         const uint8_t* path_snrs, const uint8_t* path_hashes, uint8_t path_len) {
  (void)auth_code;

  if (!pending_ping.active || tag != pending_ping.tag) {
    return;
  }

  uint8_t path_sz = 1 << (flags & 0x03);
  if (path_len < path_sz || (path_len % path_sz) != 0) {
    return;
  }

  uint8_t hop_count = path_len / path_sz;
  if (memcmp(path_hashes, pending_ping.target.pub_key, path_sz) != 0 || hop_count == 0) {
    return;
  }

  pending_ping.success = true;
  pending_ping.remote_snr = (int8_t)path_snrs[0];
  pending_ping.local_snr = (int8_t)(packet->getSNR() * 4.0f);
  pending_ping.last_rtt = millis() - pending_ping.started_at;
  pending_ping.active = false;  // this in-flight ping is resolved

  completePingAndAdvance();   // accumulate, report, schedule the next ping or summarise
}

static bool isShare(const mesh::Packet *packet) {
  if (packet->hasTransportCodes()) {
    return packet->transport_codes[0] == 0 && packet->transport_codes[1] == 0;  // codes { 0, 0 } means 'send to nowhere'
  }
  return false;
}

void MyMesh::onAdvertRecv(mesh::Packet *packet, const mesh::Identity &id, uint32_t timestamp,
                          const uint8_t *app_data, size_t app_data_len) {
  mesh::Mesh::onAdvertRecv(packet, id, timestamp, app_data, app_data_len); // chain to super impl

  // if this a zero hop advert (and not via 'Share'), add it to neighbours
  if (packet->getPathHashCount() == 0 && !isShare(packet)) {
    AdvertDataParser parser(app_data, app_data_len);
    if (parser.isValid() && parser.getType() == ADV_TYPE_REPEATER) { // just keep neigbouring Repeaters
      putNeighbour(id, timestamp, packet->getSNR());
    }
  }
}

void MyMesh::onPeerDataRecv(mesh::Packet *packet, uint8_t type, int sender_idx, const uint8_t *secret,
                            uint8_t *data, size_t len) {
  int i = matching_peer_indexes[sender_idx];
  if (i < 0 || i >= acl.getNumClients()) { // get from our known_clients table (sender SHOULD already be known in this context)
    MESH_DEBUG_PRINTLN("onPeerDataRecv: invalid peer idx: %d", i);
    return;
  }
  ClientInfo* client = acl.getClientByIdx(i);

  if (type == PAYLOAD_TYPE_REQ) { // request (from a Known admin client!)
    uint32_t timestamp;
    memcpy(&timestamp, data, 4);

    if (timestamp > client->last_req_timestamp) { // prevent replay attacks
      bool is_ota_req = (len > 4 && data[4] == REQ_TYPE_OTA_BINARY);
      int reply_len = handleRequest(client, timestamp, &data[4], len - 4);
      if (reply_len == 0) return; // invalid command

      client->last_req_timestamp = timestamp;
      client->last_activity = getRTCClock()->getCurrentTime();

      // Short OTA turnaround: always on a direct reply; on a flood reply only on
      // a temporary preset, because on the shared channel the neighbours are
      // still relaying the request we answer (same rule as the CLI branch below).
      bool reply_floods = packet->isRouteFlood() || client->out_path_len == OUT_PATH_UNKNOWN;
      bool ota_fast = is_ota_req && (!reply_floods || tempRadioApplied());
      uint32_t response_delay = ota_fast ? OTA_SERVER_RESPONSE_DELAY_MILLIS : SERVER_RESPONSE_DELAY;

      if (packet->isRouteFlood()) {
        // let this sender know path TO here, so they can use sendDirect(), and ALSO encode the response
        mesh::Packet *path = createPathReturn(client->id, secret, packet->path, packet->path_len,
                                              PAYLOAD_TYPE_RESPONSE, reply_data, reply_len);
        if (path) sendFloodReply(path, response_delay, packet->getPathHashSize());
      } else {
        mesh::Packet *reply =
            createDatagram(PAYLOAD_TYPE_RESPONSE, client->id, secret, reply_data, reply_len);
        if (reply) {
          if (client->out_path_len != OUT_PATH_UNKNOWN) { // we have an out_path, so send DIRECT
            sendDirect(reply, client->out_path, client->out_path_len, response_delay);
          } else {
            sendFloodReply(reply, response_delay, packet->getPathHashSize());
          }
        }
      }
    } else {
      MESH_DEBUG_PRINTLN("onPeerDataRecv: possible replay attack detected");
    }
  } else if (type == PAYLOAD_TYPE_TXT_MSG && len > 5 && client->isAdmin()) { // a CLI command
    uint32_t sender_timestamp;
    memcpy(&sender_timestamp, data, 4); // timestamp (by sender's RTC clock - which could be wrong)
    uint8_t flags = (data[4] >> 2);        // message attempt number, and other flags

    if (!(flags == TXT_TYPE_PLAIN || flags == TXT_TYPE_CLI_DATA || flags == TXT_TYPE_CLI_COMMAND)) {
      MESH_DEBUG_PRINTLN("onPeerDataRecv: unsupported text type received: flags=%02x", (uint32_t)flags);
    } else if (!mesh::isValidUtf8TextAndPadding(&data[5], len - 5)) {
      MESH_DEBUG_PRINTLN("onPeerDataRecv: invalid text payload! (id prefix: %02X:%02X)", client->id.pub_key[0], client->id.pub_key[1]);
      _err_flags |= ERR_EVENT_DIAG1;   // report in next Get Stats
    } else if (_reply_echo.matches(data, 5 + strnlen((const char *)&data[5], len - 5))) {
      MESH_DEBUG_PRINTLN("onPeerDataRecv: text is our own CLI reply");
    } else if (sender_timestamp >= client->last_timestamp) { // prevent replay attacks
      bool is_retry = (sender_timestamp == client->last_timestamp);
      client->last_timestamp = sender_timestamp;
      client->last_activity = getRTCClock()->getCurrentTime();

      // len can be > original length, but 'text' will be padded with zeroes
      data[len] = 0; // need to make a C string again, with null terminator
      // Short OTA turnaround: always on a direct reply; on a flood reply only on
      // a temporary preset, because on the shared channel the neighbours are
      // still relaying the command we answer and the standard delays let them.
      bool reply_floods = (client->out_path_len == OUT_PATH_UNKNOWN);
      bool ota_fast = classifyOtaCommand((char *)&data[5]) != OTA_CLI_NONE
                   && (!reply_floods || tempRadioApplied());
      uint32_t ack_delay = ota_fast ? OTA_TXT_ACK_DELAY : TXT_ACK_DELAY;
      uint32_t reply_delay = ota_fast ? OTA_CLI_REPLY_DELAY_MILLIS : CLI_REPLY_DELAY_MILLIS;

      if (flags == TXT_TYPE_PLAIN) { // for legacy CLI, send Acks
        uint32_t ack_hash; // calc truncated hash of the message timestamp + text + sender pub_key, to prove
                           // to sender that we got it
        mesh::Utils::sha256((uint8_t *)&ack_hash, 4, data, 5 + strlen((char *)&data[5]), client->id.pub_key,
                            PUB_KEY_SIZE);

        mesh::Packet *ack = createAck(ack_hash);
        if (ack) {
          if (client->out_path_len == OUT_PATH_UNKNOWN) {
            sendFloodReply(ack, ack_delay, packet->getPathHashSize());
          } else {
            sendDirect(ack, client->out_path, client->out_path_len, ack_delay);
          }
        }
      }

      // 5 header bytes + the reflected command prefix + the 160-char reply CommonCLI
      // is allowed to write. Over-long replies are dropped by createDatagram() below,
      // but they must not run off this buffer first.
      uint8_t temp[5 + CommonCLI::MAX_CMD_PREFIX_LEN + 161];
      char *command = (char *)&data[5];
      char *reply = (char *)&temp[5];
      if (is_retry) {
        *reply = 0;
      } else {
        active_cli_client = client;
        active_cli_path_hash_size = packet->getPathHashSize();
        cli_client = client;   // lets handleCommand() tell who is asking (OTA session owner)
        handleCommand(sender_timestamp, command, reply);
        cli_client = NULL;
        active_cli_client = NULL;
        active_cli_path_hash_size = PATH_HASH_SIZE;
      }
      int text_len = strlen(reply);
      if (text_len > 0) {
        uint32_t timestamp = getRTCClock()->getCurrentTimeUnique();
        if (timestamp == sender_timestamp) {
          // WORKAROUND: the two timestamps need to be different, in the CLI view
          timestamp++;
        }
        memcpy(temp, &timestamp, 4);        // mostly an extra blob to help make packet_hash unique
        temp[4] = (TXT_TYPE_CLI_DATA << 2); // NOTE: legacy was: TXT_TYPE_PLAIN
        _reply_echo.note(temp, 5 + text_len);

        auto reply = createDatagram(PAYLOAD_TYPE_TXT_MSG, client->id, secret, temp, 5 + text_len);
        if (reply) {
          if (client->out_path_len == OUT_PATH_UNKNOWN) {
            sendFloodReply(reply, reply_delay, packet->getPathHashSize());
          } else {
            sendDirect(reply, client->out_path, client->out_path_len, reply_delay);
          }
        }
      }
    } else {
      MESH_DEBUG_PRINTLN("onPeerDataRecv: possible replay attack detected");
    }
  }
}

bool MyMesh::onPeerPathRecv(mesh::Packet *packet, int sender_idx, const uint8_t *secret, uint8_t *path,
                            uint8_t path_len, uint8_t extra_type, uint8_t *extra, uint8_t extra_len) {
  // TODO: prevent replay attacks
  int i = matching_peer_indexes[sender_idx];
  bool tracing = pending_trace.session_active && pending_trace.phase == TRACE_PHASE_PROBE;
  ClientInfo* client = NULL;
  bool from_trace_target;

  if (i == TRACE_TRANSIENT_PEER_INDEX && tracing) {
    from_trace_target = true;   // only the target's own secret decrypts as the transient peer
  } else if (i >= 0 && i < acl.getNumClients()) { // get from our known_clients table (sender SHOULD already be known in this context)
    MESH_DEBUG_PRINTLN("PATH to client, path_len=%d", (uint32_t)path_len);
    client = acl.getClientByIdx(i);
    from_trace_target = tracing && client->id.matches(pending_trace.target);

    // store a copy of path, for sendDirect()
    client->out_path_len = mesh::Packet::copyPath(client->out_path, path, path_len);
    client->last_activity = getRTCClock()->getCurrentTime();
  } else {
    MESH_DEBUG_PRINTLN("onPeerPathRecv: invalid peer idx: %d", i);
    return false;
  }

  if (from_trace_target && packet->isRouteFlood() && extra_type == PAYLOAD_TYPE_RESPONSE) {
    // A login response is authenticated by the PATH ECDH/MAC, but unlike a telemetry response
    // it does not reflect our request timestamp. Recognize both the current response layout
    // and the old "OK" marker, then consume the oldest outstanding login probe. The route is
    // still exact; only a per-probe RTT would be ambiguous, so trace does not report one.
    // The official companion keys only on byte 4. Older targets used byte 5 for a non-zero
    // keep-alive interval, so it must not be constrained here.
    bool login_ok = extra_len >= 5 && extra[4] == RESP_SERVER_LOGIN_OK;
    bool legacy_login_ok = extra_len >= 6 && extra[4] == 'O' && extra[5] == 'K';
    if (login_ok || legacy_login_ok) {
      uint8_t response_hash[MAX_HASH_SIZE];
      packet->calculatePacketHash(response_hash);
      for (uint8_t j = 0; j < pending_trace.sent_count; j++) {
        if (pending_trace.sent[j].response_seen
            && memcmp(pending_trace.sent[j].response_hash, response_hash, MAX_HASH_SIZE) == 0) {
          return false;   // the same response again (seen-table eviction)
        }
      }
      for (uint8_t j = 0; j < pending_trace.sent_count; j++) {
        TraceProbeRec& rec = pending_trace.sent[j];
        if (rec.active && rec.transmitted && !millisHasNowPassed(rec.expires_at)) {
          memcpy(rec.response_hash, response_hash, MAX_HASH_SIZE);
          rec.response_seen = true;
          rec.active = false;   // one useful PATH per unique login flood
          recordTraceResponse(packet, path, path_len);
          // Mesh now sends the standard reciprocal PATH, directly along the outward path:
          // it restores the target's route to us, which its flood login handling invalidated.
          return true;
        }
      }
      return false;   // stale login response: no probe is waiting for one
    }
  }

  // NOTE: no reciprocal path send!!
  return false;
}

#define CTL_TYPE_NODE_DISCOVER_REQ   0x80
#define CTL_TYPE_NODE_DISCOVER_RESP  0x90

void MyMesh::onControlDataRecv(mesh::Packet* packet) {
  uint8_t type = packet->payload[0] & 0xF0;    // just test upper 4 bits
  if (type == CTL_TYPE_NODE_DISCOVER_REQ && packet->payload_len >= 6
      && !_prefs.disable_fwd && discover_limiter.allow(rtc_clock.getCurrentTime())
      && !isHiddenNode()   // this node wishes to NOT be discoverable
  ) {
    int i = 1;
    uint8_t  filter = packet->payload[i++];
    uint32_t tag;
    memcpy(&tag, &packet->payload[i], 4); i += 4;
    uint32_t since;
    if (packet->payload_len >= i+4) {   // optional since field
      memcpy(&since, &packet->payload[i], 4); i += 4;
    } else {
      since = 0;
    }

    if ((filter & (1 << ADV_TYPE_REPEATER)) != 0 && _prefs.discovery_mod_timestamp >= since) {
      bool prefix_only = packet->payload[0] & 1;
      uint8_t data[6 + PUB_KEY_SIZE];
      data[0] = CTL_TYPE_NODE_DISCOVER_RESP | ADV_TYPE_REPEATER;   // low 4-bits for node type
      data[1] = packet->_snr;   // let sender know the inbound SNR ( x 4)
      memcpy(&data[2], &tag, 4);     // include tag from request, for client to match to
      memcpy(&data[6], self_id.pub_key, PUB_KEY_SIZE);
      auto resp = createControlData(data, prefix_only ? 6 + 8 : 6 + PUB_KEY_SIZE);
      if (resp) {
        sendZeroHop(resp, getRetransmitDelay(resp)*4);  // apply random delay (widened x4), as multiple nodes can respond to this
      }
    }
  } else if (type == CTL_TYPE_NODE_DISCOVER_RESP && packet->payload_len >= 6) {
    uint8_t node_type = packet->payload[0] & 0x0F;
    if (node_type != ADV_TYPE_REPEATER) {
      return;
    }
    if (packet->payload_len < 6 + PUB_KEY_SIZE) {
      MESH_DEBUG_PRINTLN("onControlDataRecv: DISCOVER_RESP pubkey too short: %d", (uint32_t)packet->payload_len);
      return;
    }

    if (pending_discover_tag == 0 || millisHasNowPassed(pending_discover_until)) {
      pending_discover_tag = 0;
      return;
    }
    uint32_t tag;
    memcpy(&tag, &packet->payload[2], 4);
    if (tag != pending_discover_tag) {
      return;
    }

    mesh::Identity id(&packet->payload[6]);
    if (id.matches(self_id)) {
      return;
    }
    putNeighbour(id, rtc_clock.getCurrentTime(), packet->getSNR());
  }
}

void MyMesh::sendNodeDiscoverReq() {
  uint8_t data[10];
  data[0] = CTL_TYPE_NODE_DISCOVER_REQ; // prefix_only=0
  data[1] = (1 << ADV_TYPE_REPEATER);
  getRNG()->random(&data[2], 4); // tag
  memcpy(&pending_discover_tag, &data[2], 4);
  pending_discover_until = futureMillis(60000);
  uint32_t since = 0;
  memcpy(&data[6], &since, 4);

  auto pkt = createControlData(data, sizeof(data));
  if (pkt) {
    sendZeroHop(pkt);
  }
}

MyMesh::MyMesh(mesh::MainBoard &board, mesh::Radio &radio, mesh::MillisecondClock &ms, mesh::RNG &rng,
               mesh::RTCClock &rtc, mesh::MeshTables &tables)
    : mesh::Mesh(radio, ms, rng, rtc, *new StaticPoolPacketManager(32), tables),
      region_map(key_store), temp_map(key_store),
      _cli(board, rtc, sensors, region_map, acl, &_prefs, this),
      telemetry(MAX_PACKET_PAYLOAD - 4),
      discover_limiter(4, 120),  // max 4 every 2 minutes
      anon_limiter(4, 180)   // max 4 every 3 minutes
#if defined(WITH_RS232_BRIDGE)
      , bridge(&_prefs, WITH_RS232_BRIDGE, _mgr, &rtc)
#endif
#if defined(WITH_ESPNOW_BRIDGE)
      , bridge(&_prefs, _mgr, &rtc)
#endif
{
  last_millis = 0;
  uptime_millis = 0;
  next_local_advert = next_flood_advert = 0;
  dirty_contacts_expiry = 0;
  last_read_time = 0;
  set_radio_at = revert_radio_at = 0;
  temp_radio_for_ota = false;
  temp_radio_ota_quiet_since = 0;
  ota_owner_known = false;
  memset(ota_owner_key, 0, sizeof(ota_owner_key));
  cli_client = NULL;
  _logging = false;
  region_load_active = false;
  active_cli_client = NULL;
  active_cli_path_hash_size = PATH_HASH_SIZE;
  memset(&pending_ping, 0, sizeof(pending_ping));
  memset(&pending_trace, 0, sizeof(pending_trace));
  _local_reply_sink = NULL;
  clearFloodRetryState();
  recv_pkt_region = NULL;

#if MAX_NEIGHBOURS
  memset(neighbours, 0, sizeof(neighbours));
#endif

  // defaults
  _prefs.airtime_factor = 1.0;
  _prefs.rx_delay_base = 0.0f;   // turn off by default, was 10.0;
  _prefs.tx_delay_factor = 0.5f; // was 0.25f
  _prefs.direct_tx_delay_factor = 0.3f; // was 0.2
  StrHelper::strncpy(_prefs.node_name, ADVERT_NAME, sizeof(_prefs.node_name));
  _prefs.node_lat = ADVERT_LAT;
  _prefs.node_lon = ADVERT_LON;
  StrHelper::strncpy(_prefs.password, ADMIN_PASSWORD, sizeof(_prefs.password));
  _prefs.freq = LORA_FREQ;
  _prefs.sf = LORA_SF;
  _prefs.bw = LORA_BW;
  _prefs.cr = LORA_CR;
  _prefs.tx_power_dbm = LORA_TX_POWER;
  _prefs.advert_interval = 1;        // default to 2 minutes for NEW installs
  _prefs.flood_advert_interval = 47; // 47 hours
  _prefs.flood_max = 64;
  _prefs.flood_max_unscoped = 64;
  _prefs.flood_max_advert = 8;
  _prefs.interference_threshold = 0; // disabled
  _prefs.cad_enabled = 0;            // hardware CAD before TX (off by default; 'set cad on')
  _prefs.loop_detect = LOOP_DETECT_MINIMAL;
  _prefs.multi_acks = 1;             // default: send one extra ACK per hop for better ACK delivery

  // bridge defaults
  _prefs.bridge_enabled = 1;    // enabled
  _prefs.bridge_delay   = 500;  // milliseconds
  _prefs.bridge_pkt_src = 0;    // logTx
  _prefs.bridge_baud = 115200;  // baud rate
  _prefs.bridge_channel = 1;    // channel 1

  StrHelper::strncpy(_prefs.bridge_secret, "LVSITANOS", sizeof(_prefs.bridge_secret));

  // GPS defaults
  _prefs.gps_enabled = 0;
  _prefs.gps_interval = 0;
  _prefs.advert_loc_policy = ADVERT_LOC_PREFS;

  _prefs.adc_multiplier = 0.0f; // 0.0f means use default board multiplier

#if defined(USE_SX1262) || defined(USE_SX1268)
#ifdef SX126X_RX_BOOSTED_GAIN
  _prefs.rx_boosted_gain = SX126X_RX_BOOSTED_GAIN;
#else
  _prefs.rx_boosted_gain = 1; // enabled by default;
#endif
#endif
#ifdef RADIO_FEM_RXGAIN_DEFAULT
  _prefs.radio_fem_rxgain = RADIO_FEM_RXGAIN_DEFAULT ? 1 : 0;   // only a default: a stored value wins
#else
  _prefs.radio_fem_rxgain = 1;
#endif
  _prefs.radio_fem_txgain = 0;

  pending_discover_tag = 0;
  pending_discover_until = 0;

  memset(default_scope.key, 0, sizeof(default_scope.key));
}

void MyMesh::begin(FILESYSTEM *fs) {
  mesh::Mesh::begin();
  _fs = fs;
  // load persisted prefs
  _cli.loadPrefs(_fs);
  loadOtherPrefs();
  acl.load(_fs, self_id);
  // Anything an admin sent up to its last OTA session start stays a replay after a reboot.
  acl.loadReplayFloors(_fs);
  // TODO: key_store.begin();
  region_map.load(_fs);

  // establish default-scope
  {
    RegionEntry* r = region_map.getDefaultRegion();
    if (r) {
      region_map.getTransportKeysFor(*r, &default_scope, 1);
    } else {
#ifdef DEFAULT_FLOOD_SCOPE_NAME
      r = region_map.findByName(DEFAULT_FLOOD_SCOPE_NAME);
      if (r == NULL) {
        r = region_map.putRegion(DEFAULT_FLOOD_SCOPE_NAME, 0);  // auto-create the default scope region
        if (r) { r->flags = 0; }   // Allow-flood
      }
      if (r) {
        region_map.setDefaultRegion(r);
        region_map.getTransportKeysFor(*r, &default_scope, 1);
      }
#endif
    }
  }

#if defined(WITH_BRIDGE)
  if (_prefs.bridge_enabled) {
    bridge.begin();
  }
#endif

  loadRxPowerSaving();   // a saved choice is handed to the radio, which fits it in setParams()
  radio_driver.setParams(_prefs.freq, _prefs.bw, _prefs.sf, _prefs.cr);
  radio_driver.setTxPower(_prefs.tx_power_dbm);

  radio_driver.setRxBoostedGainMode(_prefs.rx_boosted_gain);
  MESH_DEBUG_PRINTLN("RX Boosted Gain Mode: %s",
                     radio_driver.getRxBoostedGainMode() ? "Enabled" : "Disabled");

  board.attachDynamicPrefs(_prefs.getCustom());

  updateAdvertTimer();
  updateFloodAdvertTimer();

  board.setAdcMultiplier(_prefs.adc_multiplier);

#if ENV_INCLUDE_GPS == 1
  applyGpsPrefs();
#endif
}

void MyMesh::sendFloodScoped(const TransportKey& scope, mesh::Packet* pkt, uint32_t delay_millis, uint8_t path_hash_size) {
  if (scope.isNull()) {
    sendFlood(pkt, delay_millis, path_hash_size);
  } else {
    uint16_t codes[2];
    codes[0] = scope.calcTransportCode(pkt);
    codes[1] = 0;  // REVISIT: set to 'home' Region, for sender/return region?
    sendFlood(pkt, codes, delay_millis, path_hash_size);
  }
}

void MyMesh::applyTempRadioParams(float freq, float bw, uint8_t sf, uint8_t cr, int timeout_mins) {
  set_radio_at = futureMillis(2000); // give CLI reply some time to be sent back, before applying temp radio params
  pending_freq = freq;
  pending_bw = bw;
  pending_sf = sf;
  pending_cr = cr;
  temp_radio_for_ota = false;        // set again by setTempRadioForOta() for 'tempradio ...,ota'
  temp_radio_ota_quiet_since = 0;

  // Unsigned and bounded: 'timeout_mins * 60 * 1000' in int overflows past ~35790
  // minutes, and millisHasNowPassed() needs the deadline less than 2^31 ms away.
  // CommonCLI already clamps; this keeps any other caller safe too.
  uint32_t mins = timeout_mins < 1 ? 1 : (timeout_mins > TEMP_RADIO_MAX_TIMEOUT_MINS ? TEMP_RADIO_MAX_TIMEOUT_MINS : (uint32_t)timeout_mins);
  revert_radio_at = _ms->getMillis() + 2000UL + mins * 60000UL; // schedule when to revert radio params
  if (revert_radio_at == 0) revert_radio_at = 1;   // 0 means 'no revert pending'
}

bool MyMesh::formatFileSystem() {
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  return InternalFS.format();
#elif defined(RP2040_PLATFORM)
  return LittleFS.format();
#elif defined(ESP32)
  return SPIFFS.format();
#else
#error "need to implement file system erase"
  return false;
#endif
}

void MyMesh::sendSelfAdvertisement(int delay_millis, bool flood) {
  mesh::Packet *pkt = createSelfAdvert();
  if (pkt) {
    if (flood) {
      sendFloodScoped(default_scope, pkt, delay_millis, _prefs.path_hash_mode + 1);
    } else {
      sendZeroHop(pkt, delay_millis);
    }
  } else {
    MESH_DEBUG_PRINTLN("ERROR: unable to create advertisement packet!");
  }
}

void MyMesh::updateAdvertTimer() {
  if (_prefs.advert_interval > 0) { // schedule local advert timer
    next_local_advert = futureMillis(((uint32_t)_prefs.advert_interval) * 2 * 60 * 1000);
  } else {
    next_local_advert = 0; // stop the timer
  }
}

void MyMesh::updateFloodAdvertTimer() {
  if (_prefs.flood_advert_interval > 0) { // schedule flood advert timer
    next_flood_advert = futureMillis(((uint32_t)_prefs.flood_advert_interval) * 60 * 60 * 1000);
  } else {
    next_flood_advert = 0; // stop the timer
  }
}

void MyMesh::dumpLogFile() {
#if defined(RP2040_PLATFORM)
  File f = _fs->open(PACKET_LOG_FILE, "r");
#else
  File f = _fs->open(PACKET_LOG_FILE);
#endif
  if (f) {
    while (f.available()) {
      int c = f.read();
      if (c < 0) break;
      Serial.print((char)c);
    }
    f.close();
  }
}

void MyMesh::setTxPower(int8_t power_dbm) {
  radio_driver.setTxPower(power_dbm);
}

bool MyMesh::setRxBoostedGain(bool enable) {
  return radio_driver.setRxBoostedGainMode(enable);
}

#if defined(USE_LR2021)
bool MyMesh::configSideDetectors(const uint8_t sideDetSFs[], uint8_t num, float bw) {
  return radio_driver.configSideDetectors(sideDetSFs, num, bw);
}
#endif

void MyMesh::formatNeighborsReply(char *reply) {
  char *dp = reply;

#if MAX_NEIGHBOURS
  // create copy of neighbours list, skipping empty entries so we can sort it separately from main list
  int16_t neighbours_count = 0;
  NeighbourInfo* sorted_neighbours[MAX_NEIGHBOURS];
  for (int i = 0; i < MAX_NEIGHBOURS; i++) {
    auto neighbour = &neighbours[i];
    if (neighbour->heard_timestamp > 0) {
      sorted_neighbours[neighbours_count] = neighbour;
      neighbours_count++;
    }
  }

  // sort neighbours newest to oldest
  std::sort(sorted_neighbours, sorted_neighbours + neighbours_count, [](const NeighbourInfo* a, const NeighbourInfo* b) {
    return a->heard_timestamp > b->heard_timestamp; // desc
  });

  for (int i = 0; i < neighbours_count && dp - reply < 134; i++) {
    NeighbourInfo *neighbour = sorted_neighbours[i];

    // add new line if not first item
    if (i > 0) *dp++ = '\n';

    char hex[10];
    // get 4 bytes of neighbour id as hex
    mesh::Utils::toHex(hex, neighbour->id.pub_key, 4);

    // add next neighbour
    uint32_t secs_ago = getRTCClock()->getCurrentTime() - neighbour->heard_timestamp;
    sprintf(dp, "%s:%d:%d", hex, secs_ago, neighbour->snr);
    while (*dp)
      dp++; // find end of string
  }
#endif
  if (dp == reply) { // no neighbours, need empty response
    strcpy(dp, "-none-");
    dp += 6;
  }
  *dp = 0; // null terminator
}

void MyMesh::removeNeighbor(const uint8_t *pubkey, int key_len) {
#if MAX_NEIGHBOURS
  for (int i = 0; i < MAX_NEIGHBOURS; i++) {
    NeighbourInfo *neighbour = &neighbours[i];
    if (memcmp(neighbour->id.pub_key, pubkey, key_len) == 0) {
      neighbours[i] = NeighbourInfo(); // clear neighbour entry
    }
  }
#endif
}

void MyMesh::startRegionsLoad() {
  temp_map.resetFrom(region_map);   // rebuild regions in a temp instance
  memset(load_stack, 0, sizeof(load_stack));
  load_stack[0] = &temp_map.getWildcard();
  region_load_active = true;
}

bool MyMesh::saveRegions() {
  return region_map.save(_fs);
}

void MyMesh::onDefaultRegionChanged(const RegionEntry* r) {
  if (r) {
    region_map.getTransportKeysFor(*r, &default_scope, 1);
  } else {
    memset(default_scope.key, 0, sizeof(default_scope.key));
  }
}

void MyMesh::formatStatsReply(char *reply) {
  StatsFormatHelper::formatCoreStats(reply, board, *_ms, _err_flags, getNumTxStartFails(), _mgr);
}

void MyMesh::formatRadioStatsReply(char *reply) {
  StatsFormatHelper::formatRadioStats(reply, _radio, radio_driver, getTotalAirTime(), getReceiveAirTime());
}

void MyMesh::formatPacketStatsReply(char *reply) {
  StatsFormatHelper::formatPacketStats(reply, radio_driver, getNumSentFlood(), getNumSentDirect(),
                                       getNumRecvFlood(), getNumRecvDirect());
}

void MyMesh::formatFloodStatsReply(char *reply) {
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  uint32_t resolved = _flood_retry_confirmed + _flood_retry_failed;
  uint32_t loss_permille = (resolved == 0) ? 0 : (_flood_retry_failed * 1000UL) / resolved;
  sprintf(reply,
          "{\"trk\":%lu,\"ok\":%lu,\"fail\":%lu,\"retry\":%lu,\"loss\":\"%lu.%lu%%\",\"leaf\":%d,\"max\":%d}",
          _flood_retry_tracked,
          _flood_retry_confirmed,
          _flood_retry_failed,
          _flood_retry_retransmits,
          loss_permille / 10,
          loss_permille % 10,
          floodRetryIsLeaf() ? 1 : 0,
          (int)_other_prefs.flood_max_retries);
#else
  strcpy(reply, "flood retry disabled");
#endif
}

void MyMesh::saveIdentity(const mesh::LocalIdentity &new_id) {
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  IdentityStore store(*_fs, "");
#elif defined(ESP32)
  IdentityStore store(*_fs, "/identity");
#elif defined(RP2040_PLATFORM)
  IdentityStore store(*_fs, "/identity");
#else
#error "need to define saveIdentity()"
#endif
  store.save("_main", new_id);
}

void MyMesh::clearStats() {
  radio_driver.resetStats();
  resetStats();
  ((SimpleMeshTables *)getTables())->resetStats();
}

void MyMesh::handleCommand(uint32_t sender_timestamp, char *command, char *reply) {
  if (region_load_active) {
    if (StrHelper::isBlank(command)) {  // empty/blank line, signal to terminate 'load' operation
      region_map = temp_map;  // copy over the temp instance as new current map
      region_load_active = false;

      sprintf(reply, "OK - loaded %d regions", region_map.getCount());
    } else {
      char *np = command;
      while (*np == ' ') np++;   // skip indent
      int indent = np - command;

      char *ep = np;
      while (RegionMap::is_name_char(*ep)) ep++;
      if (*ep) { *ep++ = 0; }  // set null terminator for end of name

      while (*ep && *ep != 'F') ep++;  // look for (optional) flags

      if (indent > 0 && indent < 8 && strlen(np) > 0) {
        auto parent = load_stack[indent - 1];
        if (parent) {
          auto old = region_map.findByName(np);
          auto nw = temp_map.putRegion(np, parent->id, old ? old->id : 0);  // carry-over the current ID (if name already exists)
          if (nw) {
            nw->flags = old ? old->flags : (*ep == 'F' ? 0 : REGION_DENY_FLOOD);   // carry-over flags from curr

            load_stack[indent] = nw;  // keep pointers to parent regions, to resolve parent_id's
          }
        }
      }
      reply[0] = 0;
    }
    return;
  }

  while (*command == ' ') command++; // skip leading spaces

  char* reply_start = reply;
  char cli_prefix[CommonCLI::MAX_CMD_PREFIX_LEN + 1];
  cli_prefix[0] = 0;
  // Optional "<hex-token>|" prefix (for companion radio CLI). The token is not a
  // fixed 2 chars: mccli sends 2, other clients more, and a mis-parsed prefix makes
  // the whole command unrecognisable, so measure it instead of assuming.
  uint8_t prefix_len = CommonCLI::getCommandPrefixLen(command);
  if (prefix_len > 0) {
    memcpy(cli_prefix, command, prefix_len);      // remembered for async replies (see 'ping')
    cli_prefix[prefix_len] = 0;
    memcpy(reply, command, prefix_len);           // reflect the prefix back
    reply += prefix_len;
    command += prefix_len;
  }

  // OTA commands (text transport). Classified here, on the command as it will
  // be executed, so the session guard and CommonCLI can never disagree.
  const OtaCliKind ota_kind = classifyOtaCommand(command);
  if (ota_kind != OTA_CLI_NONE) {
    // The session belongs to the admin that opened it; 'ota status' only reads.
    if (ota_kind != OTA_CLI_STATUS && isOtaBusyFor(cli_client)) {
      strcpy(reply, OTA_BUSY_REPLY);
      return;
    }
    noteOtaTraffic();
    _cli.handleCommand(sender_timestamp, command, reply);
    if (ota_kind == OTA_CLI_START && memcmp(reply, "OK", 2) == 0) {
      noteOtaSessionOpened(cli_client, sender_timestamp);   // NULL (serial console): session without an owner
    }
    return;
  }

  // RXPS first: the other stack branches append their commands at the tail of
  // this chain, and two branches adding at the same spot conflict when merged.
  if (strcmp(command, "get rxps") == 0 || strncmp(command, "set rxps ", 9) == 0) {
    handleRxPowerSavingCommand(command, reply, CLI_REPLY_SIZE - prefix_len);
  } else
  // handle ACL related commands
  if (memcmp(command, "setperm ", 8) == 0) {   // format:  setperm {pubkey-hex} {permissions-int8}
    char* hex = &command[8];
    char* sp = strchr(hex, ' ');   // look for separator char
    if (sp == NULL) {
      strcpy(reply, "Err - bad params");
    } else {
      *sp++ = 0;   // replace space with null terminator

      uint8_t pubkey[PUB_KEY_SIZE];
      int hex_len = min(sp - hex, PUB_KEY_SIZE*2);
      if (mesh::Utils::fromHex(pubkey, hex_len / 2, hex)) {
        uint8_t perms = atoi(sp);
        if (acl.applyPermissions(self_id, pubkey, hex_len / 2, perms)) {
          dirty_contacts_expiry = futureMillis(LAZY_CONTACTS_WRITE_DELAY);   // trigger acl.save()
          strcpy(reply, "OK");
        } else {
          strcpy(reply, "Err - invalid params");
        }
      } else {
        strcpy(reply, "Err - bad pubkey");
      }
    }
  } else if (sender_timestamp == 0 && strcmp(command, "get acl") == 0) {
    Serial.println("ACL:");
    for (int i = 0; i < acl.getNumClients(); i++) {
      auto c = acl.getClientByIdx(i);
      if (c->permissions == 0) continue;  // skip deleted (or guest) entries

      Serial.printf("%02X ", c->permissions);
      mesh::Utils::printHex(Serial, c->id.pub_key, PUB_KEY_SIZE);
      Serial.printf("\n");
    }
    reply[0] = 0;
  } else if (strcmp(command, "usb on") == 0) {
    strcpy(reply, meshcore_board_usb_on_demand() ? "OK - USB enabled" : "Err - USB unsupported");
  } else if (strcmp(command, "usb off") == 0) {
    strcpy(reply, meshcore_board_usb_off_demand() ? "OK - USB disabled" : "Err - USB unsupported");
  } else if (strcmp(command, "usb status") == 0) {
    if (!meshcore_board_usb_supported()) {
      strcpy(reply, "Err - USB unsupported");
    } else {
      strcpy(reply, meshcore_board_usb_is_connected() ? "> on" : "> off");
    }
  } else if (memcmp(command, "discover.neighbors", 18) == 0) {
    const char* sub = command + 18;
    while (*sub == ' ') sub++;
    if (*sub != 0) {
      strcpy(reply, "Err - discover.neighbors has no options");
    } else {
      sendNodeDiscoverReq();
      strcpy(reply, "OK - Discover sent");
    }
  } else if (strcmp(command, "ping") == 0 || memcmp(command, "ping ", 5) == 0) {
    char* arg = command + 4;
    while (*arg == ' ') arg++;
    // optional 2nd argument: number of pings to send
    int count = 1;
    char* sp = strchr(arg, ' ');
    if (sp != NULL) {
      *sp = 0;  // terminate the pubkey token
      const char* cp = sp + 1;
      while (*cp == ' ') cp++;
      if (*cp) count = atoi(cp);
    }
    if (count < 1) count = 1;
    if (count > PING_MAX_COUNT) count = PING_MAX_COUNT;

    if (*arg == 0) {
      strcpy(reply, "Usage: ping <pubkey|prefix> [count] | ping stop");
    } else if (strcmp(arg, "stop") == 0 || strcmp(arg, "cancel") == 0) {
      if (pending_ping.session_active) {
        stopPingSession();   // local or remote session alike
        strcpy(reply, "OK - ping stopped");
      } else {
        strcpy(reply, "Err - no ping in progress");
      }
    } else {
      mesh::Identity target;
      bool reply_remote = sender_timestamp != 0 && active_cli_client != NULL;
      if (resolveNodeTarget(arg, target, reply, false) &&
          startPingSession(target, (uint16_t)count, reply_remote, cli_prefix, reply)) {
        // never blocks: per-ping lines and the summary follow asynchronously from loop(),
        // to the local console or to the remote requester
        reply_start[0] = 0;
      }
    }
  } else if (strcmp(command, "trace") == 0 || memcmp(command, "trace ", 6) == 0) {
    char* arg = command + 5;
    while (*arg == ' ') arg++;
    char* end = arg + strlen(arg);
    while (end > arg && end[-1] == ' ') *--end = 0;   // trailing spaces

    if (*arg == 0) {
      strcpy(reply, "Usage: trace <pubkey|prefix> | trace stop");
    } else if (strcmp(arg, "stop") == 0 || strcmp(arg, "cancel") == 0) {
      if (pending_trace.session_active) {
        stopTraceSession();   // local or remote session alike
        strcpy(reply, "OK - trace stopped");
      } else {
        strcpy(reply, "Err - no trace in progress");
      }
    } else {
      mesh::Identity target;
      bool reply_remote = sender_timestamp != 0 && active_cli_client != NULL;
      // never blocks: 'reply' gets the start line, and the probes, the routes and the
      // summary follow asynchronously from loop(), to the local console or the requester
      if (resolveNodeTarget(arg, target, reply, true)) {
        startTraceSession(target, reply_remote, cli_prefix, reply);
      }
    }
  } else if (memcmp(command, "set flood.maxretry ", 19) == 0) {
    int val = atoi(command + 19);
    if (val < 0 || val > 10 || command[19] < '0' || command[19] > '9') {
      strcpy(reply, "Err - valid range: 0-10 (0 = off)");
    } else {
      _other_prefs.flood_max_retries = (uint8_t)val;
      if (val == 0) {
        for (auto& slot : _flood_retry) slot.active = 0;   // off: forget what was pending
      }
      _flood_retry_fail_streak = 0;
      saveOtherPrefs();
      sprintf(reply, "OK flood.maxretry=%d", val);
    }
  } else if (memcmp(command, "set flood.timeout ", 18) == 0) {
    int val = atoi(command + 18);
    if (val < 500 || val > 10000) {
      strcpy(reply, "Err - valid range: 500-10000 ms");
    } else {
      _other_prefs.flood_timeout_ms = (uint16_t)val;
      saveOtherPrefs();
      sprintf(reply, "OK flood.timeout=%d ms", val);
    }
  } else if (strcmp(command, "get flood") == 0) {
    sprintf(reply, "flood.maxretry=%d flood.timeout=%d ms",
            (int)_other_prefs.flood_max_retries,
            (int)_other_prefs.flood_timeout_ms);
  } else{
    _cli.handleCommand(sender_timestamp, command, reply);  // common CLI commands
  }
}

void MyMesh::loop() {
#ifdef WITH_BRIDGE
  bridge.loop();
#endif

  mesh::Mesh::loop();
  processFloodRetries();

  // drive an in-progress ping session (local or remote, both asynchronous)
  if (pending_ping.session_active) {
    if (pending_ping.active) {
      if (millisHasNowPassed(pending_ping.expiry_at)) {  // current ping timed out
        pending_ping.success = false;
        pending_ping.active = false;
        completePingAndAdvance();
      }
    } else if (pending_ping.next_pending && millisHasNowPassed(pending_ping.next_at)) {  // time to fire the next ping
      pending_ping.next_pending = false;
      if (!firePing(NULL)) {  // packet pool momentarily empty: retry after the pacing gap
        pending_ping.next_at = futureMillis(PING_INTERVAL_MILLIS);
        pending_ping.next_pending = true;
      }
    }
  }

  // drive an in-progress trace session (local or remote, both asynchronous)
  if (pending_trace.session_active) {
    driveTrace();
  }

  // No adverts during a firmware update: each one is a transmit the node cannot
  // receive through, landing in the middle of the client's chunk stream. A due
  // advert simply goes out once the session ends.
  const bool ota_quiet = board.isOTASessionActive();
  // Session over (finished, aborted or timed out): forget who owned it, so a
  // later session opened from the serial console does not inherit a stale owner.
  if (!ota_quiet) ota_owner_known = false;
  if (!ota_quiet && next_flood_advert && millisHasNowPassed(next_flood_advert)) {
    mesh::Packet *pkt = createSelfAdvert();
    uint32_t delay_millis = 0;
    if (pkt) sendFloodScoped(default_scope, pkt, delay_millis, _prefs.path_hash_mode + 1);

    updateFloodAdvertTimer(); // schedule next flood advert
    updateAdvertTimer();      // also schedule local advert (so they don't overlap)
  } else if (!ota_quiet && next_local_advert && millisHasNowPassed(next_local_advert)) {
    mesh::Packet *pkt = createSelfAdvert();
    if (pkt) sendZeroHop(pkt);

    updateAdvertTimer(); // schedule next local advert
  }

  if (set_radio_at && millisHasNowPassed(set_radio_at)) { // apply pending (temporary) radio params
    set_radio_at = 0;                                     // clear timer
    radio_driver.setParams(pending_freq, pending_bw, pending_sf, pending_cr);
    MESH_DEBUG_PRINTLN("Temp radio params");
    if (temp_radio_for_ota) temp_radio_ota_quiet_since = millis() | 1;   // 0 means 'not watching'
  }

  // A preset set up for a firmware update ('tempradio ...,ota') is dropped once no
  // OTA traffic has arrived for TEMP_RADIO_OTA_IDLE_MILLIS: none ever came, or the
  // client stopped - finished, failed, or lost mid-transfer with the session still
  // open. Otherwise the node stays unreachable on the short preset until the
  // tempradio timeout (often 20 min). A live transfer talks far more often.
  // Signed compare: the '| 1' marker can put the stamp 1 ms in the future, and an
  // unsigned difference would then wrap and drop the preset mid-transfer.
  const bool ota_preset_idle = temp_radio_ota_quiet_since
      && (int32_t)(millis() - temp_radio_ota_quiet_since) > (int32_t)TEMP_RADIO_OTA_IDLE_MILLIS;

  if (revert_radio_at && (ota_preset_idle || millisHasNowPassed(revert_radio_at))) { // revert radio params to orig
    revert_radio_at = 0;                                        // clear timer
    temp_radio_ota_quiet_since = 0;
    radio_driver.setParams(_prefs.freq, _prefs.bw, _prefs.sf, _prefs.cr);
    MESH_DEBUG_PRINTLN("Radio params restored");
  }

  uint32_t curr = getRTCClock()->getCurrentTime();
  if (curr >= last_read_time + SENSOR_READ_INTERVAL_SECS) {
    telemetry.reset();
    telemetry.addVoltage(TELEM_CHANNEL_SELF, (float)board.getBattMilliVolts() / 1000.0f);
    // query other sensors -- target specific
    sensors.querySensors(0xFF, telemetry);  // allow all telemetry permissions
  	// This MCU temperature will be overridden by external sensors (if any)
    float temperature = board.getMCUTemperature();
    if (!isnan(temperature)) {   // Supported boards with built-in temperature sensor. ESP32-C3 may return NAN
      telemetry.addTemperature(TELEM_CHANNEL_SELF, temperature);    // Built-in MCU Temperature
    }

    // compare with previous telemetry, check if any deltas are greater than subscriber minimums
    for (int i = 0; i < acl.getNumClients(); i++) {
      auto c = acl.getClientByIdx(i);
      if (c->permissions == 0 || c->extra.sensor.scope_region_id == 0 || c->extra.sensor.min_deltas_len == 0) continue;  // skip deleted entries, or Not subscribed to deltas
      RegionEntry* r = region_map.findById(c->extra.sensor.scope_region_id);
      if (r == NULL) continue;   // unknown region scope
      if (curr > c->extra.sensor.expiry_timestamp) continue;  // subscription now expired
      if (telemHasChanged(c)) {
        TransportKey scope;
        if (region_map.getTransportKeysFor(*r, &scope, 1) > 0) {
          uint8_t tlen = telemetry.getSize();
          memcpy(reply_data, &c->extra.sensor.push_tag, 4);
          uint32_t timestamp = getRTCClock()->getCurrentTimeUnique();
          memcpy(&reply_data[4], &timestamp, 4);
          memcpy(&reply_data[8], telemetry.getBuffer(), tlen);

          mesh::Packet* reply = createDatagram(PAYLOAD_TYPE_RESPONSE, c->id, c->shared_secret, reply_data, 8 + tlen);
          if (reply) {
            if (c->out_path_len != OUT_PATH_UNKNOWN) {  // we have an out_path, so send DIRECT
              sendDirect(reply, c->out_path, c->out_path_len, 0);
            } else {
              sendFloodScoped(scope, reply, 0, _prefs.path_hash_mode + 1);
            }
          }
        }
      }
    }

    last_read_time = curr;
  }

  // is pending dirty contacts write needed?
  if (dirty_contacts_expiry && millisHasNowPassed(dirty_contacts_expiry)) {
    acl.save(_fs);
    dirty_contacts_expiry = 0;
  }

  // update uptime
  uint32_t now = millis();
  uptime_millis += now - last_millis;
  last_millis = now;
}

// To check if there is pending work
bool MyMesh::hasPendingWork() const {
#if defined(WITH_BRIDGE)
  if (bridge.isRunning()) return true;  // bridge needs WiFi radio, can't sleep
#endif
  // a ping session is paced (PING_INTERVAL_MILLIS) and timed out (PING_TIMEOUT_MILLIS)
  // from loop(): sleeping in between would stretch both
  if (pending_ping.session_active) return true;
  // likewise a trace: its probes are paced, and their replies collected, from loop()
  if (pending_trace.session_active) return true;
#if ENABLE_FLOOD_CONDITIONAL_RETRY == 1
  // A retry that is still due must not be slept through. At the edge of the mesh
  // (leaf) nothing will be retransmitted, and a relay heard wakes the radio anyway.
  if (!floodRetryIsLeaf()) {
    for (const auto& slot : _flood_retry) {
      if (slot.active) return true;
    }
  }
#endif
  return _mgr->getOutboundTotal() > 0;
}
