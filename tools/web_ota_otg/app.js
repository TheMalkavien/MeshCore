const MAX_MESH_CMD_TEXT_LEN = 160;
// Longueur du jeton d'appariement des commandes CLI. 2 chiffres hexa, pas plus :
// voir MeshCoreSerialClient.nextCliToken() pour la contrainte firmware.
const CLI_TOKEN_HEX_LEN = 2;
const CLI_TOKEN_MASK = (1 << (CLI_TOKEN_HEX_LEN * 4)) - 1;
const REPEATER_CMD_TOKEN_LEN = CLI_TOKEN_HEX_LEN + 1; // "ab|"
const OTA_WRITE_CMD_PREFIX = "ota write ";
const OTA_BINARY_REQ_TYPE = 0x70;
const OTA_BIN_OP = {
  START: 1,
  BEGIN: 2,
  WRITE: 3,
  END: 4,
  STATUS: 5,
  ABORT: 6,
};
// Plafond réel de la chaîne : la trame série du companion (MAX_FRAME_SIZE =
// 176) porte 40 octets d'en-tête + chunk, soit chunk <= 136. Au-delà, la trame
// est tronquée et la cible rejette silencieusement chaque write (vérifié sur
// le terrain avec 160). 132 garde une marge et reste la valeur éprouvée.
const OTA_BINARY_MAX_CHUNK = 132;
const OTA_BEGIN_ANY_BOARD = 0x80;
// Silence après un STATUS resté sans réponse, avant d'émettre à nouveau : délai
// de réponse de la cible (40 ms), écoute avant émission (jusqu'à ~400 ms), puis
// la réponse elle-même (~50 ms à SF5). En dessous, une réponse tardive percute
// la requête suivante.
const OTA_STATUS_QUIET_MS = 700;
// Réparation par NACK sélectif : tentatives de STATUS de confirmation après un
// renvoi, rounds au plus par bloc, et rounds consécutifs sans progrès tolérés
// avant de se replier sur le rembobinage.
const OTA_REPAIR_STATUS_ATTEMPTS = 3;
const OTA_REPAIR_MAX_ROUNDS = 12;
const OTA_REPAIR_MAX_STALLS = 3;
const OTA_END_ATTEMPTS = 3;
// Date de génération de l'outil, affichée dans l'en-tête pour savoir d'un coup
// d'œil si la page chargée est la dernière. Tenue à jour par stamp.sh, avec la
// meta 'ota-tool-build' et le '?v=' de index.html.
const OTA_TOOL_BUILD = "2026-12-08 11:30";
// ERR_CODE_TABLE_FULL du companion : file TX pleine. Les erreurs d'envoi le
// portent en suffixe '(code=N)' (voir sendOtaBinaryCmd et consorts) ; le motif
// ancré évite de prendre code=30..39 pour lui.
const ERR_CODE_TABLE_FULL = 3;
const TABLE_FULL_ERROR_RE = new RegExp(`\\(code=${ERR_CODE_TABLE_FULL}\\)$`);
function isCompanionTableFull(err) {
  return TABLE_FULL_ERROR_RE.test(String(err || ""));
}
const CMD_GET_DEVICE_TIME = 5;
const CMD_RESET_PATH = 13;
const CMD_SET_DEVICE_TIME = 6;
const CMD_SET_RADIO_PARAMS = 11;
const CMD_SET_TUNING_PARAMS = 21;
const CMD_GET_TUNING_PARAMS = 43;
const CMD_ADD_UPDATE_CONTACT = 9;
const CMD_GET_CUSTOM_VARS = 40;
const CMD_SET_CUSTOM_VAR = 41;
// MeshCore.h : taille max (en octets) d'un out_path memorise pour un contact.
const MAX_PATH_SIZE = 64;
// ContactInfo.h : out_path_len == 0xFF => "aucun chemin connu", le prochain
// envoi part en flood. 0 => chemin direct sans relais (zero saut).
const OUT_PATH_UNKNOWN = 0xff;

// out_path_len n'est PAS un nombre d'octets ni un nombre de sauts : c'est le
// champ path_len packe de Packet.h.
//   bits 0-5 : nombre de sauts   (getPathHashCount)
//   bits 6-7 : taille de hash -1 (getPathHashSize, 4 = reserve/invalide)
// Longueur utile en octets = sauts x taille. Ainsi 0x40 = hashes de 2 octets et
// ZERO saut, c'est-a-dire un chemin direct - pas "64 sauts".
// OUT_PATH_UNKNOWN (0xFF) code une taille de 4, invalide, donc sans collision
// possible avec un chemin reel.
function pathHopCount(pathLen) {
  return Number(pathLen) & 63;
}

function pathHashSize(pathLen) {
  return ((Number(pathLen) >> 6) & 3) + 1;
}

function pathByteLen(pathLen) {
  return pathHopCount(pathLen) * pathHashSize(pathLen);
}

// Meme regle que mesh::Packet::isValidPathLen, plus la sentinelle "inconnu".
function isValidPathLen(pathLen) {
  const v = Number(pathLen);
  if (!Number.isInteger(v) || v < 0 || v > 0xff) return false;
  if (v === OUT_PATH_UNKNOWN) return true;
  if (pathHashSize(v) === 4) return false; // reserve
  return pathByteLen(v) <= MAX_PATH_SIZE;
}

// Chemin direct : zero saut, quelle que soit la taille de hash du noeud. On
// conserve les bits de taille pour que l'enregistrement reste coherent avec le
// mode de hash configure sur le companion (CMD_SET_PATH_HASH_MODE).
function directPathLenFrom(pathLen) {
  const v = Number(pathLen);
  if (!Number.isInteger(v) || v === OUT_PATH_UNKNOWN || pathHashSize(v) === 4) return 0;
  return v & 0xc0;
}
// Facteur de budget d'airtime du companion pendant l'OTA. Le dispatcher
// maintient une réserve de 100 ms et attend (airtime/duty) après chaque TX :
// même à 0.25 (80%), l'inter-paquet reste ~t/0.8 et la file se remplit dès que
// l'alimentation va plus vite. 0 = duty 100% : plus aucune attente de budget,
// le gap d'alimentation devient l'unique régulateur. Restauré en fin d'OTA.
const OTA_AIRTIME_FACTOR = 0;

const PACKET_TYPE = {
  OK: 0,
  ERROR: 1,
  CONTACT_START: 2,
  CONTACT: 3,
  CONTACT_END: 4,
  SELF_INFO: 5,
  MSG_SENT: 6,
  CONTACT_MSG_RECV: 7,
  CURR_TIME: 9,
  NO_MORE_MSGS: 10,
  DEVICE_INFO: 13,
  CONTACT_MSG_RECV_V3: 16,
  CUSTOM_VARS: 21,
  TUNING_PARAMS: 23,
  MESSAGES_WAITING: 0x83,
  LOGIN_SUCCESS: 0x85,
  LOGIN_FAILED: 0x86,
  BINARY_RESPONSE: 0x8c,
};

const CONTACT_TYPE = {
  COMPANION: 1,
  REPEATER: 2,
  ROOM_SERVER: 3,
  SENSOR: 4,
};

const WEBUSB_REQ_SET_LINE_CODING = 0x20;
const WEBUSB_REQ_SET_CONTROL_LINE_STATE = 0x22;
const WEBUSB_CDC_CLASS_CONTROL = 0x02;
const WEBUSB_CDC_CLASS_DATA = 0x0a;
const WEBUSB_DEFAULT_PACKET_SIZE = 64;
const MESHCORE_BLE_SERVICE_UUID = "6e400001-b5a3-f393-e0a9-e50e24dcca9e";
const MESHCORE_BLE_RX_UUID = "6e400002-b5a3-f393-e0a9-e50e24dcca9e";
const MESHCORE_BLE_TX_UUID = "6e400003-b5a3-f393-e0a9-e50e24dcca9e";
const XIP_BASE = 0x10000000;
const UF2_MAGIC_START0 = 0x0a324655;
const UF2_MAGIC_START1 = 0x9e5d5157;
const UF2_MAGIC_END = 0x0ab16f30;
const UF2_FLAG_NO_FLASH = 0x00000001;
const UF2_FLAG_FAMILY_ID_PRESENT = 0x00002000;
const UF2_RP2040_FAMILY_ID = 0xe48bff56;
const UF2_NRF52840_FAMILY_ID = 0xada52840;
// Base d'implantation de l'image selon la famille : le RP2040 mappe sa flash en
// XIP, le nRF52840 place l'app juste apres le SoftDevice S140. La cible attend
// une image qui commence exactement a cette adresse, sinon le vecteur de reset
// tombe a cote.
const UF2_FAMILY_BASE = {
  [UF2_RP2040_FAMILY_ID]: XIP_BASE,
  [UF2_NRF52840_FAMILY_ID]: 0x26000,
};
// Le RP2040 a aussi des images liées derrière un bootloader (voir
// describeRp2040Layout) : leur UF2 commence à l'origine de l'app, pas en XIP_BASE.
// La cible vérifie ensuite que la table des vecteurs correspond à son layout.
const UF2_RP2040_ALT_BASES = [0x10004000, 0x10007000];
const NRF52_APP_BASE = 0x26000;
const UF2_MAX_PADDING_BYTES = 16 * 1024 * 1024;
const WEBUSB_DEVICE_FILTERS = [
  { vendorId: 0x2e8a }, // Raspberry Pi / RP2040
  { vendorId: 0x10c4 }, // Silicon Labs CP210x
  { vendorId: 0x1a86 }, // QinHeng CH34x
  { classCode: WEBUSB_CDC_CLASS_CONTROL },
  { classCode: WEBUSB_CDC_CLASS_DATA },
];

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: false });

function nowTime() {
  const d = new Date();
  return d.toLocaleTimeString("fr-FR", { hour12: false });
}

// Minuterie hors du fil principal. Un onglet en arrière-plan voit ses setTimeout
// bridés (1 s au mieux, jusqu'à 1 min après quelques minutes) : la cadence
// d'alimentation des chunks, réglée à la dizaine de millisecondes, s'effondrait
// dès que l'utilisateur changeait d'onglet. Les minuteries d'un Web Worker ne
// sont pas bridées. Le worker n'est utilisé qu'après avoir répondu à un ping :
// s'il ne peut pas être créé (file://, CSP, WebView ancienne) ou tombe en
// erreur, sleep() retombe sur setTimeout, comme avant.
const timerWorkerState = { worker: null, ready: false, failed: false, seq: 0, pending: new Map() };

function failTimerWorker() {
  const st = timerWorkerState;
  st.failed = true;
  st.ready = false;
  try { st.worker?.terminate(); } catch {}
  st.worker = null;
  // Ne laisser aucun sleep() en suspens : on les relâche tout de suite, un
  // délai écourté une fois vaut mieux qu'une OTA figée.
  const waiting = Array.from(st.pending.values());
  st.pending.clear();
  for (const resolve of waiting) setTimeout(resolve, 0);
}

function startTimerWorker() {
  const st = timerWorkerState;
  if (st.worker || st.failed) return;
  if (typeof Worker !== "function" || typeof Blob !== "function" || typeof URL?.createObjectURL !== "function") {
    st.failed = true;
    return;
  }
  try {
    const src = "onmessage=function(e){var d=e.data;"
      + "setTimeout(function(){postMessage(d.id);},d.ms);};";
    const url = URL.createObjectURL(new Blob([src], { type: "text/javascript" }));
    const worker = new Worker(url);
    worker.onmessage = (e) => {
      if (e.data === 0) {
        st.ready = true; // réponse au ping
        return;
      }
      const resolve = st.pending.get(e.data);
      if (resolve) {
        st.pending.delete(e.data);
        resolve();
      }
    };
    worker.onerror = () => failTimerWorker();
    st.worker = worker;
    worker.postMessage({ id: 0, ms: 0 });
  } catch {
    failTimerWorker();
  }
}

function timerWorkerActive() {
  return timerWorkerState.ready && !timerWorkerState.failed;
}

function sleep(ms) {
  const st = timerWorkerState;
  if (!st.worker && !st.failed) startTimerWorker();
  if (!timerWorkerActive()) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
  return new Promise((resolve) => {
    st.seq += 1;
    const id = st.seq;
    st.pending.set(id, resolve);
    try {
      st.worker.postMessage({ id, ms: Math.max(0, Number(ms) || 0) });
    } catch {
      failTimerWorker();
    }
  });
}

function normalizeHex(value) {
  return String(value || "").replace(/[^0-9a-fA-F]/g, "").toLowerCase();
}

function hexToBytes(hex) {
  const clean = normalizeHex(hex);
  if (clean.length % 2 !== 0) {
    throw new Error("hex invalide (longueur impaire)");
  }
  const out = new Uint8Array(clean.length / 2);
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Number.parseInt(clean.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function bytesToHex(bytes) {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function parseU32LE(bytes, offset) {
  return (
    (bytes[offset] || 0) |
    ((bytes[offset + 1] || 0) << 8) |
    ((bytes[offset + 2] || 0) << 16) |
    ((bytes[offset + 3] || 0) << 24)
  ) >>> 0;
}

function u32ToBytesLE(value) {
  const v = value >>> 0;
  return new Uint8Array([v & 0xff, (v >> 8) & 0xff, (v >> 16) & 0xff, (v >> 24) & 0xff]);
}

function concatBytes(...parts) {
  let total = 0;
  for (const p of parts) total += p.length;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
}

function lowerFileName(file) {
  return String(file?.name || "").trim().toLowerCase();
}

function formatByteCount(bytes) {
  const value = Number(bytes) || 0;
  if (value < 1024) return `${value} o`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
  return `${(value / (1024 * 1024)).toFixed(2)} MiB`;
}

function parseUf2FamilyIds(bytes) {
  const ids = new Set();
  const blockCount = Math.floor(bytes.length / 512);
  for (let blockNo = 0; blockNo < blockCount; blockNo += 1) {
    const offset = blockNo * 512;
    const magic0 = parseU32LE(bytes, offset);
    const magic1 = parseU32LE(bytes, offset + 4);
    const magicEnd = parseU32LE(bytes, offset + 508);
    if (magic0 !== UF2_MAGIC_START0 || magic1 !== UF2_MAGIC_START1 || magicEnd !== UF2_MAGIC_END) {
      continue;
    }
    const flags = parseU32LE(bytes, offset + 8);
    if ((flags & UF2_FLAG_NO_FLASH) !== 0) {
      continue;
    }
    if ((flags & UF2_FLAG_FAMILY_ID_PRESENT) !== 0) {
      ids.add(parseU32LE(bytes, offset + 28) >>> 0);
    }
  }
  return ids;
}

function convertUf2ToBin(bytes) {
  appendLog(`UF2: analyse ${Math.floor(bytes.length / 512)} blocs (${formatByteCount(bytes.length)})`);
  if (!(bytes instanceof Uint8Array) || bytes.length < 512 || (bytes.length % 512) !== 0) {
    throw new Error("UF2 invalide (taille non multiple de 512)");
  }

  const familyIds = parseUf2FamilyIds(bytes);
  if (familyIds.size > 0) {
    appendLog(`UF2: familles détectées ${Array.from(familyIds, (id) => `0x${id.toString(16).padStart(8, "0")}`).join(", ")}`);
  } else {
    appendLog("UF2: aucun family id explicite, poursuite en mode compatible");
  }
  const knownFamilies = Array.from(familyIds).filter((id) => id in UF2_FAMILY_BASE);
  if (familyIds.size > 0 && knownFamilies.length === 0) {
    const ids = Array.from(familyIds, (id) => `0x${id.toString(16).padStart(8, "0")}`).join(", ");
    throw new Error(`UF2 d'une famille non supportee (${ids})`);
  }
  const family = knownFamilies.length > 0 ? knownFamilies[0] : UF2_RP2040_FAMILY_ID;

  const blockCount = bytes.length / 512;
  const blocks = [];
  for (let blockNo = 0; blockNo < blockCount; blockNo += 1) {
    const offset = blockNo * 512;
    const magic0 = parseU32LE(bytes, offset);
    const magic1 = parseU32LE(bytes, offset + 4);
    const magicEnd = parseU32LE(bytes, offset + 508);
    if (magic0 !== UF2_MAGIC_START0 || magic1 !== UF2_MAGIC_START1 || magicEnd !== UF2_MAGIC_END) {
      throw new Error(`UF2 invalide (bloc ${blockNo} corrompu)`);
    }

    const flags = parseU32LE(bytes, offset + 8);
    if ((flags & UF2_FLAG_NO_FLASH) !== 0) {
      continue;
    }

    const targetAddr = parseU32LE(bytes, offset + 12) >>> 0;
    const payloadSize = parseU32LE(bytes, offset + 16) >>> 0;
    const familyId = parseU32LE(bytes, offset + 28) >>> 0;
    if (payloadSize === 0 || payloadSize > 476) {
      throw new Error(`UF2 invalide (payload bloc ${blockNo})`);
    }
    if ((flags & UF2_FLAG_FAMILY_ID_PRESENT) !== 0 && familyId !== family) {
      continue;
    }

    blocks.push({
      targetAddr,
      payload: bytes.slice(offset + 32, offset + 32 + payloadSize),
    });
  }

  if (blocks.length === 0) {
    throw new Error("UF2 vide ou sans bloc flash exploitable");
  }

  blocks.sort((a, b) => a.targetAddr - b.targetAddr);
  const baseAddr = blocks[0].targetAddr >>> 0;
  const expectedBase = UF2_FAMILY_BASE[family];
  const altBases = family === UF2_RP2040_FAMILY_ID ? UF2_RP2040_ALT_BASES : [];
  if (baseAddr !== expectedBase && !altBases.includes(baseAddr)) {
    throw new Error(
      `UF2 inattendu: adresse de base 0x${baseAddr.toString(16)} `
      + `(attendu 0x${expectedBase.toString(16)})`
    );
  }

  const chunks = [];
  let currentAddr = baseAddr;
  for (const block of blocks) {
    if (block.targetAddr < currentAddr) {
      throw new Error("UF2 invalide (blocs hors ordre)");
    }
    const padding = block.targetAddr - currentAddr;
    if (padding > UF2_MAX_PADDING_BYTES) {
      throw new Error("UF2 invalide (trou trop grand)");
    }
    if (padding > 0) {
      chunks.push(new Uint8Array(padding));
    }
    chunks.push(block.payload);
    currentAddr = block.targetAddr + block.payload.length;
  }

  const out = concatBytes(...chunks);
  appendLog(`UF2: ${blocks.length} blocs flash retenus, binaire reconstruit ${formatByteCount(out.length)}`);
  return out;
}

// Les cibles nRF52 (RAK, Heltec T114, ...) ne produisent pas de .bin : la
// sortie PlatformIO est un Intel HEX implante a 0x26000, juste apres le
// SoftDevice. On le reconstruit ici en binaire contigu, en ignorant les
// enregistrements hors region applicative (UICR, MBR) que certains outils
// ajoutent.
function convertIntelHexToBin(bytes) {
  const text = textDecoder.decode(bytes);
  const lines = text.split(/\r?\n/);
  const segments = [];
  let base = 0;
  let skipped = 0;

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i].trim();
    if (!line) continue;
    if (!line.startsWith(":")) {
      throw new Error(`HEX invalide (ligne ${i + 1}: pas de ':')`);
    }
    const raw = hexToBytes(line.slice(1));
    if (raw.length < 5) {
      throw new Error(`HEX invalide (ligne ${i + 1} trop courte)`);
    }
    let sum = 0;
    for (const b of raw) sum = (sum + b) & 0xff;
    if (sum !== 0) {
      throw new Error(`HEX invalide (checksum ligne ${i + 1})`);
    }

    const count = raw[0];
    const addr = (raw[1] << 8) | raw[2];
    const type = raw[3];
    const data = raw.slice(4, 4 + count);
    if (data.length !== count) {
      throw new Error(`HEX invalide (ligne ${i + 1} tronquee)`);
    }

    if (type === 0x00) {
      const absolute = base + addr;
      // Region applicative uniquement : en dessous c'est le SoftDevice, au
      // dessus le bootloader, et l'UICR vit a 0x10001000.
      if (absolute < NRF52_APP_BASE || absolute >= 0xf4000) {
        skipped += data.length;
        continue;
      }
      segments.push({ addr: absolute, data });
    } else if (type === 0x01) {
      break;
    } else if (type === 0x04) {
      base = ((data[0] << 8) | data[1]) * 65536;
    } else if (type === 0x02) {
      base = ((data[0] << 8) | data[1]) * 16;
    }
  }

  if (segments.length === 0) {
    throw new Error("HEX sans donnee dans la region applicative nRF52");
  }
  if (skipped > 0) {
    appendLog(`HEX: ${skipped} octets hors region applicative ignores (UICR/MBR)`);
  }

  segments.sort((a, b) => a.addr - b.addr);
  const lo = segments[0].addr;
  if (lo !== NRF52_APP_BASE) {
    throw new Error(
      `HEX inattendu: adresse de base 0x${lo.toString(16)} `
      + `(attendu 0x${NRF52_APP_BASE.toString(16)})`
    );
  }
  let hi = lo;
  for (const s of segments) hi = Math.max(hi, s.addr + s.data.length);

  const out = new Uint8Array(hi - lo).fill(0xff);
  for (const s of segments) out.set(s.data, s.addr - lo);
  appendLog(
    `HEX: ${segments.length} enregistrements, image 0x${lo.toString(16)}..0x${hi.toString(16)} `
    + `(${formatByteCount(out.length)})`
  );
  return out;
}

// Paquet DFU nRF52 (.zip) : c'est l'autre sortie de la toolchain nRF52, a cote
// du .hex, et celle que tout le monde a sous la main pour un flash DFU normal.
// Il contient l'image applicative brute implantee a 0x26000, un init packet
// (.dat) qui ne concerne que le protocole DFU de Nordic, et un manifeste.
//
// On lit le manifeste plutot que de deviner : un paquet peut aussi transporter
// un SoftDevice ou un bootloader, et envoyer une de ces images-la comme
// firmware applicatif briquerait le noeud. Seule une entree 'application'
// seule est acceptee.

const ZIP_EOCD_SIG = 0x06054b50;
const ZIP_CDIR_SIG = 0x02014b50;
const ZIP_LOCAL_SIG = 0x04034b50;

function parseU16LE(bytes, offset) {
  return ((bytes[offset] || 0) | ((bytes[offset + 1] || 0) << 8)) >>> 0;
}

// Lecture minimale d'un zip : repertoire central, puis en-tetes locaux. Les
// entrees stockees (methode 0) sont tranchees telles quelles, les entrees
// deflatees (methode 8) passent par DecompressionStream, deja utilise ailleurs
// dans cet outil. Pas de zip64 : un firmware ne s'en approche pas.
async function readZipEntries(bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.length < 22) {
    throw new Error("ZIP invalide (trop court)");
  }

  let eocd = -1;
  const searchFrom = Math.max(0, bytes.length - (22 + 65535));
  for (let i = bytes.length - 22; i >= searchFrom; i -= 1) {
    if (parseU32LE(bytes, i) === ZIP_EOCD_SIG) {
      eocd = i;
      break;
    }
  }
  if (eocd < 0) {
    throw new Error("ZIP invalide (fin de repertoire central introuvable)");
  }

  const entryCount = parseU16LE(bytes, eocd + 10);
  let pos = parseU32LE(bytes, eocd + 16);
  const entries = new Map();

  for (let i = 0; i < entryCount; i += 1) {
    if (parseU32LE(bytes, pos) !== ZIP_CDIR_SIG) {
      throw new Error(`ZIP invalide (entree ${i} du repertoire central)`);
    }
    const method = parseU16LE(bytes, pos + 10);
    const compressedSize = parseU32LE(bytes, pos + 20);
    const uncompressedSize = parseU32LE(bytes, pos + 24);
    const nameLen = parseU16LE(bytes, pos + 28);
    const extraLen = parseU16LE(bytes, pos + 30);
    const commentLen = parseU16LE(bytes, pos + 32);
    const localOffset = parseU32LE(bytes, pos + 42);
    const name = textDecoder.decode(bytes.slice(pos + 46, pos + 46 + nameLen));

    if (parseU32LE(bytes, localOffset) !== ZIP_LOCAL_SIG) {
      throw new Error(`ZIP invalide (en-tete local de ${name})`);
    }
    const dataStart = localOffset + 30
      + parseU16LE(bytes, localOffset + 26)
      + parseU16LE(bytes, localOffset + 28);
    const raw = bytes.slice(dataStart, dataStart + compressedSize);

    let content;
    if (method === 0) {
      content = raw;
    } else if (method === 8) {
      if (typeof DecompressionStream !== "function") {
        throw new Error(`ZIP: entree ${name} deflatee, DecompressionStream indisponible`);
      }
      const stream = new Blob([raw]).stream().pipeThrough(new DecompressionStream("deflate-raw"));
      content = new Uint8Array(await new Response(stream).arrayBuffer());
    } else {
      throw new Error(`ZIP: methode de compression ${method} non supportee (${name})`);
    }
    if (content.length !== uncompressedSize) {
      throw new Error(`ZIP: taille incoherente pour ${name}`);
    }

    entries.set(name, content);
    pos += 46 + nameLen + extraLen + commentLen;
  }

  return entries;
}

async function extractDfuZipImage(bytes) {
  const entries = await readZipEntries(bytes);
  appendLog(`ZIP: ${entries.size} entrees (${Array.from(entries.keys()).join(", ")})`);

  const manifestRaw = entries.get("manifest.json");
  if (!manifestRaw) {
    throw new Error("ZIP sans manifest.json (ce n'est pas un paquet DFU nRF52)");
  }

  let manifest;
  try {
    manifest = JSON.parse(textDecoder.decode(manifestRaw)).manifest;
  } catch (e) {
    throw new Error(`manifest.json illisible (${e.message})`);
  }
  if (!manifest) {
    throw new Error("manifest.json sans section 'manifest'");
  }

  // Un paquet mixte reflasherait le SoftDevice ou le bootloader : hors sujet
  // ici, et destructeur si on l'ecrivait a 0x26000 comme une application.
  const forbidden = ["softdevice", "bootloader", "softdevice_bootloader"];
  const present = forbidden.filter((k) => manifest[k]);
  if (present.length > 0) {
    throw new Error(
      `Paquet DFU contenant ${present.join(" + ")} : l'OTA mesh ne met a jour que `
      + "l'application. Utilise un paquet applicatif seul, ou le .hex."
    );
  }
  if (!manifest.application || !manifest.application.bin_file) {
    throw new Error("Paquet DFU sans image applicative");
  }

  const binName = String(manifest.application.bin_file);
  const bin = entries.get(binName);
  if (!bin) {
    throw new Error(`ZIP: ${binName} annonce par le manifeste mais absent`);
  }
  appendLog(
    `ZIP: image applicative ${binName} (${formatByteCount(bin.length)}), `
    + "implantation 0x" + NRF52_APP_BASE.toString(16)
  );
  return bin;
}

async function gzipBytes(bytes) {
  appendLog(`GZIP: compression démarrée (${formatByteCount(bytes.length)})`);
  const sourceStream = new Blob([bytes]).stream();
  appendLog("GZIP: pipeline Blob.stream -> CompressionStream créé");
  const compressed = await new Response(
    sourceStream.pipeThrough(new CompressionStream("gzip"))
  ).arrayBuffer();
  const out = new Uint8Array(compressed);
  appendLog(`GZIP: compression terminée (${formatByteCount(out.length)})`);
  return out;
}

async function gunzipBytes(bytes) {
  const sourceStream = new Blob([bytes]).stream();
  const decompressed = await new Response(
    sourceStream.pipeThrough(new DecompressionStream("gzip"))
  ).arrayBuffer();
  const out = new Uint8Array(decompressed);
  appendLog(`GZIP: décompression ${formatByteCount(bytes.length)} -> ${formatByteCount(out.length)}`);
  return out;
}

// La cible annonce sa capacité gzip dans la réponse START via 'gz=' : gz=1 →
// décompression embarquée, gz=0 → image brute exigée (ESP32 sans inflater).
// Les firmwares RP2040 antérieurs à ce jeton décompressent nativement via le
// bootloader arduino-pico, d'où le défaut à true en son absence.
function targetSupportsGzip(startReply) {
  const m = /gz=([01])/.exec(String(startReply || ""));
  return m ? m[1] === "1" : true;
}

function chooseFirmwareVariant(startReply, variants) {
  if (!variants) return null;
  if (targetSupportsGzip(startReply)) {
    return variants.gz || variants.raw || null;
  }
  if (variants.raw) return variants.raw;
  throw new Error(
    "La cible exige un .bin brut (gz=0) mais seule la forme gzip est disponible "
    + "(source .gz non décompressable dans ce navigateur)."
  );
}

// En reprise de session, la capacité gzip n'est pas re-annoncée : on identifie
// la forme (gzip ou brute) déjà en cours par la taille totale de la session.
function matchFirmwareVariantBySize(variants, total) {
  if (!variants || !Number.isFinite(total)) return null;
  if (variants.gz && variants.gz.bytes.length === total) return variants.gz;
  if (variants.raw && variants.raw.bytes.length === total) return variants.raw;
  return null;
}

function isWebSerialPortLike(port) {
  return Boolean(
    port
    && typeof port.open === "function"
    && port.readable
    && port.writable
  );
}

function isWebUsbDeviceLike(device) {
  return Boolean(
    device
    && typeof device.open === "function"
    && typeof device.transferIn === "function"
    && typeof device.transferOut === "function"
  );
}

function isWebBleDeviceLike(device) {
  return Boolean(
    device
    && device.gatt
    && typeof device.gatt.connect === "function"
  );
}

function getUsbBrowserPreference() {
  const ua = String(navigator.userAgent || "").toLowerCase();
  const platform = String(navigator.platform || "").toLowerCase();
  if (ua.includes("android")) return "webusb";
  if (platform.includes("win") || platform.includes("mac") || platform.includes("linux")) return "webserial";
  return "auto";
}

function configurationHasBulkPair(cfg) {
  for (const iface of cfg?.interfaces || []) {
    for (const alt of iface.alternates || []) {
      const inEp = (alt.endpoints || []).some((ep) => ep.type === "bulk" && ep.direction === "in");
      const outEp = (alt.endpoints || []).some((ep) => ep.type === "bulk" && ep.direction === "out");
      if (inEp && outEp) return true;
    }
  }
  return false;
}

function listWebUsbBulkCandidates(device) {
  const cfg = device?.configuration;
  if (!cfg || !Array.isArray(cfg.interfaces)) return [];

  const controlIfaces = [];
  for (const iface of cfg.interfaces) {
    for (const alt of iface.alternates || []) {
      if (alt.interfaceClass === WEBUSB_CDC_CLASS_CONTROL) {
        controlIfaces.push(iface.interfaceNumber);
        break;
      }
    }
  }

  const candidates = [];
  for (const iface of cfg.interfaces) {
    for (const alt of iface.alternates || []) {
      const inEp = (alt.endpoints || []).find((ep) => ep.type === "bulk" && ep.direction === "in");
      const outEp = (alt.endpoints || []).find((ep) => ep.type === "bulk" && ep.direction === "out");
      if (!inEp || !outEp) continue;

      let controlInterfaceNumber = iface.interfaceNumber;
      if (alt.interfaceClass === WEBUSB_CDC_CLASS_DATA) {
        const prev = iface.interfaceNumber - 1;
        if (controlIfaces.includes(prev)) {
          controlInterfaceNumber = prev;
        } else if (controlIfaces.length > 0) {
          controlInterfaceNumber = controlIfaces[0];
        }
      } else if (controlIfaces.length > 0) {
        controlInterfaceNumber = controlIfaces[0];
      }

      candidates.push({
        interfaceNumber: iface.interfaceNumber,
        alternateSetting: alt.alternateSetting || 0,
        inEndpoint: inEp.endpointNumber,
        outEndpoint: outEp.endpointNumber,
        inPacketSize: Number(inEp.packetSize || WEBUSB_DEFAULT_PACKET_SIZE),
        outPacketSize: Number(outEp.packetSize || WEBUSB_DEFAULT_PACKET_SIZE),
        classCode: alt.interfaceClass,
        controlInterfaceNumber,
      });
    }
  }

  candidates.sort((a, b) => {
    const rank = (c) => {
      if (c.classCode === WEBUSB_CDC_CLASS_DATA) return 0;
      if (c.classCode === 0xff) return 1; // vendor specific
      return 2;
    };
    return rank(a) - rank(b);
  });
  return candidates;
}

function formatWebUsbCandidateLabel(candidate) {
  return `if${candidate.interfaceNumber}/alt${candidate.alternateSetting}/cls0x${Number(candidate.classCode).toString(16)} in${candidate.inEndpoint} out${candidate.outEndpoint}`;
}

function selectPreferredWebUsbCandidates(candidates) {
  const cdcData = candidates.filter((c) => c.classCode === WEBUSB_CDC_CLASS_DATA);
  if (cdcData.length > 0) {
    return {
      claimCandidates: cdcData,
      skippedCandidates: candidates.filter((c) => c.classCode !== WEBUSB_CDC_CLASS_DATA),
      mode: "cdc_data",
    };
  }

  const cdcAny = candidates.filter(
    (c) => c.classCode === WEBUSB_CDC_CLASS_CONTROL || c.classCode === WEBUSB_CDC_CLASS_DATA
  );
  if (cdcAny.length > 0) {
    return {
      claimCandidates: cdcAny,
      skippedCandidates: candidates.filter(
        (c) => c.classCode !== WEBUSB_CDC_CLASS_CONTROL && c.classCode !== WEBUSB_CDC_CLASS_DATA
      ),
      mode: "cdc_any",
    };
  }

  return {
    claimCandidates: candidates,
    skippedCandidates: [],
    mode: "generic",
  };
}

function maxOtaChunkForOffset(offset) {
  const fixedLen = REPEATER_CMD_TOKEN_LEN + OTA_WRITE_CMD_PREFIX.length + String(offset).length + 1;
  const availableHex = MAX_MESH_CMD_TEXT_LEN - fixedLen;
  if (availableHex < 2) return 0;
  return Math.floor(availableHex / 2);
}

function estimateOtaChunkCount(totalSize, preferredChunk) {
  if (totalSize <= 0) return 0;
  let offset = 0;
  let count = 0;
  while (offset < totalSize) {
    const maxChunk = maxOtaChunkForOffset(offset);
    if (maxChunk < 1) return 0;
    const step = Math.min(preferredChunk, maxChunk, totalSize - offset);
    offset += step;
    count += 1;
  }
  return count;
}

function estimateOtaChunkIndex(offset, preferredChunk) {
  if (offset <= 0) return 0;
  let sent = 0;
  let count = 0;
  while (sent < offset) {
    const maxChunk = maxOtaChunkForOffset(sent);
    if (maxChunk < 1) break;
    const step = Math.min(preferredChunk, maxChunk, offset - sent);
    sent += step;
    count += 1;
  }
  return count;
}

function parseOtaStatus(text) {
  const m = /(\d+)\s*\/\s*(\d+)/.exec(text || "");
  if (!m) return null;
  const status = {
    done: Number.parseInt(m[1], 10),
    total: Number.parseInt(m[2], 10),
    missing: [],
    selectiveNack: /\bnack=miss\b/.test(text || ""),
  };
  // NACK sélectif (cibles récentes) : 'miss=<off>+<len>,...' liste les trous
  // du bloc de staging courant — seuls ces octets sont à réémettre, au lieu
  // de rembobiner tout le lot à 'done'. Absent sur les cibles anciennes.
  const missM = /miss=([0-9+,]+)/.exec(text || "");
  if (missM) {
    for (const tok of missM[1].split(",")) {
      const mm = /^(\d+)\+(\d+)$/.exec(tok);
      if (mm) {
        const off = Number.parseInt(mm[1], 10);
        const len = Number.parseInt(mm[2], 10);
        if (len > 0) status.missing.push({ off, len });
      }
    }
  }
  // Bitmap complet (cibles annonçant 'mb=1', sur demande) : ' mb=<base>:<chunk>:<hex>',
  // un bit par emplacement de chunk du bloc courant (1 = incomplet), bit de poids
  // faible d'abord, 4 bits par chiffre hexa. Contrairement à 'miss=' (8 trous au
  // plus, sans la fin de bloc), il est exhaustif.
  const mbM = /\bmb=(\d+):(\d+):([0-9a-f]+)/i.exec(text || "");
  if (mbM) {
    const base = Number.parseInt(mbM[1], 10);
    const chunk = Number.parseInt(mbM[2], 10);
    const blkM = /blk=(\d+)/.exec(text || "");
    const blockEnd = base + (blkM ? Number.parseInt(blkM[1], 10) : Number.POSITIVE_INFINITY);
    const bits = mbM[3];
    const slots = bits.length * 4;
    const missing = [];
    let runStart = -1;
    for (let s = 0; s <= slots; s += 1) {
      const bit = s < slots ? (Number.parseInt(bits[s >> 2], 16) >> (s & 3)) & 1 : 0;
      if (bit && runStart < 0) runStart = s;
      if (!bit && runStart >= 0) {
        const off = base + (runStart * chunk);
        const end = Math.min(base + (s * chunk), blockEnd);   // dernier emplacement partiel
        if (end > off) missing.push({ off, len: end - off });
        runStart = -1;
      }
    }
    status.missing = missing;
    status.exhaustive = true;
  }
  return status;
}

// Table des vecteurs attendue par une image RP2040, lue dans ses premiers octets.
// Image standard : boot2 de 256 octets, vecteurs à +0x100. Image liée derrière un
// bootloader (flasheur ESP32, dual OTA) : vecteurs à 0. Le reset handler suit la
// table, sa page de 4 Ko donne l'origine. 0 si ce n'est pas une image RP2040.
// Même règle que RP2040OTAController (imageVectorTable), qui annonce 'vtor='.
function rp2040ImageVectorTable(bytes) {
  if (!bytes || bytes.length < 0x108) return 0;
  const looks = (o) => {
    const sp = parseU32LE(bytes, o) >>> 0;
    const reset = parseU32LE(bytes, o + 4) >>> 0;
    const addr = (reset & ~1) >>> 0;
    return (sp & 3) === 0 && sp >= 0x20000000 && sp <= 0x20082000
      && (reset & 1) === 1 && addr >= 0x10000000 && addr < 0x11000000;
  };
  if (looks(0)) return (parseU32LE(bytes, 4) & ~0xfff) >>> 0;
  if (looks(0x100)) return (((parseU32LE(bytes, 0x104) & ~0xfff) >>> 0) + 0x100) >>> 0;
  return 0;
}

function describeRp2040Layout(vtor) {
  switch (vtor >>> 0) {
    case 0x10000100: return "standard (0x10000000)";
    case 0x10004000: return "derrière le flasheur ESP32 (0x10004000, env _ota_esp32)";
    case 0x10007000: return "dual OTA (0x10007000, env _dual_ota_lora)";
    case 0: return "non reconnue (pas une image RP2040 brute)";
    default: return `vecteurs à 0x${(vtor >>> 0).toString(16)}`;
  }
}

function throwIfWrongImage(replyText) {
  if (/wrong image/i.test(String(replyText || ""))) {
    throw new Error(`Image refusée par la cible : ${String(replyText).trim()}`);
  }
}

// Réponse définitive « plus de session » : STATUS répond 'OTA idle', WRITE/END
// répondent 'Err - OTA not started'. Inutile d'insister, la session n'existe plus
// côté cible (reboot, expiration, abort venu d'ailleurs).
function isOtaSessionGoneReply(text) {
  return /\bidle\b|\bnot started\b/i.test(String(text || ""));
}

// Identité de carte annoncée par la cible : champ optionnel 'board=<id>', où
// qu'il soit dans la réponse START. Absent sur les firmwares qui ne l'annoncent
// pas : null, et l'appelant garde alors le comportement historique.
// L'identifiant désigne la CARTE (répertoire de variant, cf. tools/ota_board_id.py),
// pas l'environnement : passer d'un env à l'autre de la même carte (repeater →
// repeater_lora_ota, room server…) compare donc égal, sans dérogation.
function parseOtaBoardId(text) {
  const m = /(?:^|[\s(,;])board=([A-Za-z0-9._\-+]{1,48})/.exec(String(text || ""));
  return m ? m[1] : null;
}

// Marqueur d'identité de carte embarqué dans l'image NON compressée :
// 'MCOTA-BOARD:<id>' en ASCII, terminé par un octet nul. null s'il est absent
// (image antérieure au marqueur) ou mal formé.
const OTA_BOARD_MARKER = "MCOTA-BOARD:";
const OTA_BOARD_ID_MAX = 48;

function findImageBoardMarker(bytes) {
  if (!bytes || bytes.length <= OTA_BOARD_MARKER.length) return null;
  const pat = [];
  for (let i = 0; i < OTA_BOARD_MARKER.length; i += 1) pat.push(OTA_BOARD_MARKER.charCodeAt(i));
  const first = pat[0];
  const last = bytes.length - pat.length;
  for (let i = bytes.indexOf(first); i >= 0 && i < last; i = bytes.indexOf(first, i + 1)) {
    let k = 1;
    while (k < pat.length && bytes[i + k] === pat[k]) k += 1;
    if (k < pat.length) continue;
    let id = "";
    let terminated = false;
    for (let j = i + pat.length; j < bytes.length && id.length <= OTA_BOARD_ID_MAX; j += 1) {
      const c = bytes[j];
      if (c === 0) {
        terminated = true;
        break;
      }
      if (c < 0x21 || c > 0x7e) break; // pas un identifiant ASCII imprimable
      id += String.fromCharCode(c);
    }
    // Une occurrence invalide (chaîne de format '%s', texte d'aide…) n'arrête
    // pas la recherche : le vrai marqueur peut suivre.
    if (terminated && id.length > 0 && id.length <= OTA_BOARD_ID_MAX) return id;
  }
  return null;
}

// 'match' / 'mismatch' seulement si les DEUX identités sont connues ; sinon
// 'unknown' : ancien firmware ou ancienne image, rien n'est bloqué.
function compareBoardIdentity(startReply, rawImage) {
  const target = parseOtaBoardId(startReply);
  const image = findImageBoardMarker(rawImage);
  let verdict = "unknown";
  if (target && image) verdict = target === image ? "match" : "mismatch";
  return { verdict, target, image };
}

// Image ESP32 (esp_image_header_t) : magic 0xE9, puis une application porte
// esp_app_desc_t (magic 0xABCD5432) au début de son premier segment, soit à
// l'offset 0x20. Un bootloader commence aussi par 0xE9 mais n'a pas ce
// descripteur. Une image « fusionnée » (merged, celle qu'on flashe à l'offset 0
// par USB) contient la table de partitions (entrées 0xAA 0x50) à 0x8000, avec le
// bootloader à 0x0 (S3/C3) ou 0x1000 (ESP32 classique, précédé de 0xFF).
//   kind : 'esp32-app' | 'esp32-merged' | 'esp32-not-app' | 'other'
const ESP32_IMAGE_MAGIC = 0xe9;
const ESP32_APP_DESC_MAGIC = 0xabcd5432;

function classifyEsp32Image(bytes) {
  if (!bytes || bytes.length < 0x30) return { kind: "other" };
  const appDesc = bytes[0] === ESP32_IMAGE_MAGIC && (parseU32LE(bytes, 0x20) >>> 0) === ESP32_APP_DESC_MAGIC;
  const segments = bytes[1];
  if (appDesc && segments >= 1 && segments <= 16) return { kind: "esp32-app" };
  const partTable = bytes.length > 0x8002 && bytes[0x8000] === 0xaa && bytes[0x8001] === 0x50;
  const bootAt0 = bytes[0] === ESP32_IMAGE_MAGIC;
  const bootAt1000 = bytes.length > 0x1000 && bytes[0] === 0xff && bytes[0x1000] === ESP32_IMAGE_MAGIC;
  if (partTable && (bootAt0 || bootAt1000)) return { kind: "esp32-merged" };
  if (bootAt0) return { kind: "esp32-not-app" };
  return { kind: "other" };
}

// Durée d'émission d'un paquet LoRa (ms), formule Semtech : en-tête explicite,
// CRC, préambule de 16 symboles comme MeshCore.
function loraAirtimeMs(payloadLen, bwKhz, sf, cr, preambleSyms = 16) {
  const tsym = (2 ** sf) / bwKhz;
  const lowDataRate = tsym >= 16 ? 1 : 0;
  const crNum = clamp(cr - 4, 1, 4);
  const num = (8 * payloadLen) - (4 * sf) + 28 + 16;
  const payloadSyms = 8 + (Math.max(0, Math.ceil(num / (4 * (sf - (2 * lowDataRate))))) * (crNum + 4));
  return (preambleSyms + 4.25 + payloadSyms) * tsym;
}

// Ordre de grandeur de la durée d'un transfert binaire, volontairement
// pessimiste (checkpoint tous les 4 Ko comme les cibles anciennes) : il sert à
// dimensionner la durée du tempradio et à prévenir sur un preset lent, pas à
// promettre un temps. Calé sur le relevé terrain SF5/BW250 (~48 ms par paquet,
// ~850 ms par checkpoint).
function estimateOtaTransferSeconds(payloadBytes, chunkSize, preset) {
  const size = Number(payloadBytes) || 0;
  const chunk = clamp(Number(chunkSize) || OTA_BINARY_MAX_CHUNK, 16, OTA_BINARY_MAX_CHUNK);
  const norm = normalizeRadioPreset({ freq: preset?.freq ?? 869.525, bw: preset?.bw, sf: preset?.sf, cr: preset?.cr });
  if (size <= 0 || !norm) return null;
  // Plaintext = 11 octets d'en-tête + chunk, paddé AES par 16, + MAC et en-tête mesh.
  const writePacket = (Math.ceil((chunk + 11) / 16) * 16) + 6;
  const perChunkMs = loraAirtimeMs(writePacket, norm.bw, norm.sf, norm.cr) + 8;
  const perCheckpointMs = 600 + loraAirtimeMs(22, norm.bw, norm.sf, norm.cr) + loraAirtimeMs(70, norm.bw, norm.sf, norm.cr);
  const chunks = Math.ceil(size / chunk);
  const checkpoints = Math.ceil(size / 4096) + 1;
  return ((chunks * perChunkMs) + (checkpoints * perCheckpointMs)) / 1000;
}

function parseOtaOffsetError(text) {
  const m = /Err - offset (\d+) expected (\d+)/i.exec(text || "");
  if (!m) return null;
  return { got: Number.parseInt(m[1], 10), expected: Number.parseInt(m[2], 10) };
}

function formatEpochUtc(epochSecs) {
  if (!Number.isFinite(epochSecs) || epochSecs <= 0) return "?";
  return new Date(epochSecs * 1000).toISOString().replace("T", " ").slice(0, 19);
}

function formatDuration(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return "-";
  if (seconds < 60) return `${seconds.toFixed(1)}s`;
  const min = Math.floor(seconds / 60);
  return `${min}m ${(seconds - (min * 60)).toFixed(1)}s`;
}

function clamp(value, minValue, maxValue) {
  return Math.max(minValue, Math.min(maxValue, value));
}

function formatRadioValue(value, decimals = 3) {
  if (!Number.isFinite(Number(value))) return "-";
  return Number(value).toFixed(decimals).replace(/\.?0+$/, "");
}

function normalizeRadioPreset(preset) {
  if (!preset) return null;
  const freq = Number(preset.freq);
  const bw = Number(preset.bw);
  const sf = Math.trunc(Number(preset.sf));
  const cr = Math.trunc(Number(preset.cr));
  if (!Number.isFinite(freq) || !Number.isFinite(bw) || !Number.isFinite(sf) || !Number.isFinite(cr)) {
    return null;
  }
  if (freq < 300.0 || freq > 2500.0) return null;
  if (bw < 7.0 || bw > 500.0) return null;
  if (sf < 5 || sf > 12) return null;
  if (cr < 5 || cr > 8) return null;
  return { freq, bw, sf, cr };
}

function extractRadioPresetFromSelfInfo(selfInfo) {
  if (!selfInfo) return null;
  return normalizeRadioPreset({
    freq: selfInfo.radio_freq,
    bw: selfInfo.radio_bw,
    sf: selfInfo.radio_sf,
    cr: selfInfo.radio_cr,
  });
}

function safeAdd32(x, y) {
  const lsw = (x & 0xffff) + (y & 0xffff);
  const msw = (x >>> 16) + (y >>> 16) + (lsw >>> 16);
  return (((msw & 0xffff) << 16) | (lsw & 0xffff)) >>> 0;
}

function rotl32(x, n) {
  return ((x << n) | (x >>> (32 - n))) >>> 0;
}

function md5Digest(bytes) {
  const s = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
    5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
    4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
  ];

  const k = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee,
    0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
    0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa,
    0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
    0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
    0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05,
    0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039,
    0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
    0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
  ];

  const origLen = bytes.length >>> 0;
  const padLen = ((56 - ((origLen + 1) % 64)) + 64) % 64;
  const totalLen = origLen + 1 + padLen + 8;
  const msg = new Uint8Array(totalLen);
  msg.set(bytes);
  msg[origLen] = 0x80;

  const bitLenLo = (origLen << 3) >>> 0;
  const bitLenHi = (origLen >>> 29) >>> 0;
  msg[totalLen - 8] = bitLenLo & 0xff;
  msg[totalLen - 7] = (bitLenLo >>> 8) & 0xff;
  msg[totalLen - 6] = (bitLenLo >>> 16) & 0xff;
  msg[totalLen - 5] = (bitLenLo >>> 24) & 0xff;
  msg[totalLen - 4] = bitLenHi & 0xff;
  msg[totalLen - 3] = (bitLenHi >>> 8) & 0xff;
  msg[totalLen - 2] = (bitLenHi >>> 16) & 0xff;
  msg[totalLen - 1] = (bitLenHi >>> 24) & 0xff;

  let a0 = 0x67452301;
  let b0 = 0xefcdab89;
  let c0 = 0x98badcfe;
  let d0 = 0x10325476;

  const x = new Uint32Array(16);
  for (let offset = 0; offset < totalLen; offset += 64) {
    for (let i = 0; i < 16; i += 1) {
      const j = offset + (i * 4);
      x[i] = (msg[j]) | (msg[j + 1] << 8) | (msg[j + 2] << 16) | (msg[j + 3] << 24);
    }

    let a = a0;
    let b = b0;
    let c = c0;
    let d = d0;

    for (let i = 0; i < 64; i += 1) {
      let f = 0;
      let g = 0;

      if (i < 16) {
        f = (b & c) | ((~b) & d);
        g = i;
      } else if (i < 32) {
        f = (d & b) | ((~d) & c);
        g = ((5 * i) + 1) % 16;
      } else if (i < 48) {
        f = b ^ c ^ d;
        g = ((3 * i) + 5) % 16;
      } else {
        f = c ^ (b | (~d));
        g = (7 * i) % 16;
      }

      const temp = d;
      d = c;
      c = b;
      const sum = safeAdd32(a, safeAdd32(f >>> 0, safeAdd32(k[i], x[g] >>> 0)));
      b = safeAdd32(b, rotl32(sum, s[i]));
      a = temp;
    }

    a0 = safeAdd32(a0, a);
    b0 = safeAdd32(b0, b);
    c0 = safeAdd32(c0, c);
    d0 = safeAdd32(d0, d);
  }

  const out = new Uint8Array(16);
  const words = [a0, b0, c0, d0];
  for (let i = 0; i < 4; i += 1) {
    const w = words[i] >>> 0;
    out[(i * 4)] = w & 0xff;
    out[(i * 4) + 1] = (w >>> 8) & 0xff;
    out[(i * 4) + 2] = (w >>> 16) & 0xff;
    out[(i * 4) + 3] = (w >>> 24) & 0xff;
  }
  return out;
}

function md5Hex(bytes) {
  return bytesToHex(md5Digest(bytes));
}

function estimateRejectedChunks(localOffset, serverOffset, chunkSize) {
  if (!Number.isFinite(localOffset) || !Number.isFinite(serverOffset)) return 0;
  if (serverOffset >= localOffset) return 0;
  const step = Math.max(1, Number(chunkSize) || 1);
  return Math.max(1, Math.ceil((localOffset - serverOffset) / step));
}

// A full companion TX slot becomes available roughly every 48 ms on the
// measured SF5/BW250 path. The producer deliberately uses the companion queue
// for overlap; when it fills, wait slightly beyond one dispatcher slot.
function otaBusyRetryDelay(noAckGapMs, busyOrdinal = 1) {
  const base = Math.max(55, Number(noAckGapMs) || 0);
  return Math.min(180, base + (20 * Math.max(0, busyOrdinal - 1)));
}

function estimateOtaRadioProfile(radioBwKhz, radioSf, radioCr) {
  const bw = Number(radioBwKhz);
  const sfRaw = Number(radioSf);
  const crRaw = Number(radioCr);
  if (!Number.isFinite(bw) || !Number.isFinite(sfRaw) || !Number.isFinite(crRaw) || bw <= 0) {
    return null;
  }

  const sf = Math.trunc(clamp(sfRaw, 5, 12));
  const cr = Math.trunc(clamp(crRaw, 5, 8));

  const symRatio = (2 ** (sf - 7)) * (250.0 / bw);
  const crFactor = clamp(cr / 5.0, 1.0, 1.8);
  const airFactor = clamp(symRatio * crFactor, 0.1, 20.0);

  // Le plaintext chiffre = 11 octets d'en-tete + chunk, padde AES par blocs de
  // 16 : les tailles ≡ 5 (mod 16) evitent tout octet de padding transmis pour
  // rien (117 -> 128 exact, 101 -> 112, 85 -> 96, 69 -> 80). 132 est garde au
  // palier haut : au plafond de la trame serie du companion (chunk <= 136),
  // +15 octets utiles battent 1 octet de padding economise.
  let chunkBinary = 69;
  if (airFactor <= 1.2) chunkBinary = 132;
  else if (airFactor <= 2.5) chunkBinary = 117;
  else if (airFactor <= 5.0) chunkBinary = 101;
  else if (airFactor <= 10.0) chunkBinary = 85;

  let chunkText = 48;
  if (airFactor <= 1.2) chunkText = 80;
  else if (airFactor <= 2.5) chunkText = 72;
  else if (airFactor <= 5.0) chunkText = 64;
  else if (airFactor <= 10.0) chunkText = 56;

  // The firmware suppresses every per-write ACK in binary transport (no more
  // ACK/STATUS collision), so larger batches between STATUS checkpoints are safe.
  // On very slow links (high airFactor) the STATUS round-trip dominates wall-clock,
  // so batching aggressively is the main lever for OTA duration.
  let ackEvery = 6;
  if (airFactor <= 0.25) ackEvery = 12;
  else if (airFactor <= 0.6) ackEvery = 10;
  else if (airFactor <= 1.2) ackEvery = 8;
  else if (airFactor <= 2.5) ackEvery = 6;
  else if (airFactor <= 5.0) ackEvery = 5;
  else if (airFactor <= 10.0) ackEvery = 4;

  // Feed the companion queue in short bursts. Its dispatcher drains more
  // slowly, but pacing every producer write at the radio rate (~50 ms) throws
  // away the queue's useful overlap. Actual saturation is handled by the
  // code=3 flow-control retry, slightly beyond one dispatcher slot.
  const noAckGapSec = clamp(0.015 + (0.025 * airFactor), 0.015, 0.45);
  const checkpointTimeoutSec = clamp(0.9 + (0.9 * airFactor), 1.5, 12.0);
  const statusTimeoutSec = clamp(1.4 + (1.2 * airFactor), 2.0, 12.0);

  return {
    bwKhz: bw,
    sf,
    cr,
    airFactor,
    chunkBinary,
    chunkText,
    ackEvery,
    noAckGapSec,
    checkpointTimeoutSec,
    statusTimeoutSec,
  };
}

function computeAutoOtaSettingsFromProfile(profile) {
  if (!profile) {
    return {
      profile: null,
      chunkSize: 96,
      ackEvery: 1,
      noAckGapMs: 50,
      checkpointTimeoutMs: 1000,
      statusTimeoutMs: 4000,
      ackSettleGapMs: 30,
    };
  }

  const noAckGapMs = Math.round(profile.noAckGapSec * 1000.0);
  const checkpointTimeoutMs = Math.round(profile.checkpointTimeoutSec * 1000.0);
  return {
    profile,
    chunkSize: profile.chunkBinary,
    ackEvery: profile.ackEvery,
    noAckGapMs,
    checkpointTimeoutMs,
    statusTimeoutMs: Math.round(profile.statusTimeoutSec * 1000.0),
    ackSettleGapMs: Math.round(clamp(noAckGapMs * 0.5, 10, 200)),
  };
}

function computeAutoOtaSettings(selfInfo) {
  const profile = estimateOtaRadioProfile(
    selfInfo?.radio_bw,
    selfInfo?.radio_sf,
    selfInfo?.radio_cr
  );
  return computeAutoOtaSettingsFromProfile(profile);
}

class MeshCoreSerialClient {
  constructor(logger) {
    this.log = logger;
    this.port = null;
    this.reader = null;
    this.writer = null;
    this.usbDevice = null;
    this.usbDataInterface = null;
    this.usbControlInterface = null;
    this.usbInEndpoint = null;
    this.usbOutEndpoint = null;
    this.usbInPacketSize = WEBUSB_DEFAULT_PACKET_SIZE;
    this.usbOutPacketSize = WEBUSB_DEFAULT_PACKET_SIZE;
    this.bleDevice = null;
    this.bleServer = null;
    this.bleRxCharacteristic = null;
    this.bleTxCharacteristic = null;
    this.bleNotificationHandler = null;
    this.bleDisconnectHandler = null;
    this.ws = null;
    this._tcpResolve = null;
    this._tcpReject = null;
    this.transport = null;
    this.connected = false;
    this.rxPending = [];
    this.waiters = [];
    this.seq = Date.now() & CLI_TOKEN_MASK;
    // Ecart (secondes) entre la RTC du noeud client et l'horloge du navigateur,
    // et dernier horodatage CLI emis. Voir nextCliTimestamp().
    this.nodeClockOffsetSecs = 0;
    this.lastCliTimestamp = 0;
    this.messageQueue = [];
    this.maxMessageQueue = 512;
    this.binaryQueue = [];
    this.maxBinaryQueue = 256;
    this.contactsByKey = {};
    this.contactsScanTmp = {};
    this.onEvent = null;
    this.onDisconnected = null;
    this.writeChain = Promise.resolve();
  }

  async connect(portOrDevice, baudrate) {
    if (isWebSerialPortLike(portOrDevice)) {
      await this.connectSerial(portOrDevice, baudrate);
      return;
    }
    if (isWebUsbDeviceLike(portOrDevice)) {
      await this.connectWebUsb(portOrDevice, baudrate);
      return;
    }
    if (isWebBleDeviceLike(portOrDevice)) {
      await this.connectBle(portOrDevice);
      return;
    }
    throw new Error("transport non supporté");
  }

  async connectSerial(port, baudrate) {
    if (!port) throw new Error("port USB manquant");
    this.port = port;
    await this.port.open({
      baudRate: baudrate,
      dataBits: 8,
      stopBits: 1,
      parity: "none",
      flowControl: "none",
    });
    this.reader = this.port.readable.getReader();
    this.writer = this.port.writable.getWriter();
    this.transport = "web_serial";
    this.connected = true;
    this.rxPending = [];
    this.readLoopSerial();
  }

  async connectWebUsb(device, baudrate = 115200) {
    if (!device) throw new Error("périphérique USB manquant");

    this.usbDevice = device;
    await this.usbDevice.open();
    this.log(
      `WebUSB open: vid=0x${Number(this.usbDevice.vendorId || 0).toString(16)} `
      + `pid=0x${Number(this.usbDevice.productId || 0).toString(16)}`
    );
    if (!this.usbDevice.configuration) {
      const cfgs = Array.isArray(this.usbDevice.configurations)
        ? this.usbDevice.configurations
        : [];
      if (cfgs.length > 0) {
        const preferredCfg = cfgs.find((cfg) => configurationHasBulkPair(cfg)) || cfgs[0];
        this.log(`WebUSB selectConfiguration: ${preferredCfg.configurationValue}`);
        await this.usbDevice.selectConfiguration(preferredCfg.configurationValue);
      } else {
        this.log("WebUSB selectConfiguration: fallback #1");
        await this.usbDevice.selectConfiguration(1);
      }
    }

    const candidates = listWebUsbBulkCandidates(this.usbDevice);
    if (candidates.length < 1) {
      throw new Error("interface CDC bulk IN/OUT non trouvée");
    }
    this.log(
      `WebUSB candidates: ${candidates
        .map((c) => formatWebUsbCandidateLabel(c))
        .join(", ")}`
    );

    const preferred = selectPreferredWebUsbCandidates(candidates);
    if (preferred.skippedCandidates.length > 0) {
      this.log(
        `WebUSB ignored non-serial candidates: ${preferred.skippedCandidates
          .map((c) => formatWebUsbCandidateLabel(c))
          .join(", ")}`
      );
    }

    let selected = null;
    let lastClaimErr = null;
    for (const c of preferred.claimCandidates) {
      try {
        this.log(`WebUSB claim try: if${c.interfaceNumber}`);
        await this.usbDevice.claimInterface(c.interfaceNumber);
        if (c.alternateSetting && c.alternateSetting > 0) {
          await this.usbDevice.selectAlternateInterface(c.interfaceNumber, c.alternateSetting);
        }
        this.log(`WebUSB claim ok: if${c.interfaceNumber}`);
        selected = c;
        break;
      } catch (e) {
        lastClaimErr = e;
        this.log(`WebUSB claim failed: if${c.interfaceNumber} -> ${e.message}`);
        try { await this.usbDevice.releaseInterface(c.interfaceNumber); } catch {}
      }
    }

    if (!selected) {
      const hint = preferred.mode === "generic"
        ? "interface USB bulk indisponible."
        : "interface CDC série détectée mais verrouillée par l'OS; utiliser Web Serial si disponible.";
      const details = preferred.claimCandidates
        .map((c) => `if${c.interfaceNumber}/cls0x${Number(c.classCode).toString(16)}`)
        .join(", ");
      throw new Error(`Unable to claim interface: ${hint} candidates=[${details}] ${lastClaimErr ? `(${lastClaimErr.message})` : ""}`.trim());
    }

    this.usbDataInterface = selected.interfaceNumber;
    this.usbControlInterface = selected.controlInterfaceNumber;
    this.usbInEndpoint = selected.inEndpoint;
    this.usbOutEndpoint = selected.outEndpoint;
    this.usbInPacketSize = Math.max(8, selected.inPacketSize || WEBUSB_DEFAULT_PACKET_SIZE);
    this.usbOutPacketSize = Math.max(8, selected.outPacketSize || WEBUSB_DEFAULT_PACKET_SIZE);

    if (
      this.usbControlInterface !== null
      && this.usbControlInterface !== undefined
      && this.usbControlInterface !== this.usbDataInterface
    ) {
      try {
        await this.usbDevice.claimInterface(this.usbControlInterface);
      } catch {
        // Optional.
      }
    }

    try {
      const lineCoding = new Uint8Array(7);
      const baud = Number(baudrate) || 115200;
      lineCoding[0] = baud & 0xff;
      lineCoding[1] = (baud >> 8) & 0xff;
      lineCoding[2] = (baud >> 16) & 0xff;
      lineCoding[3] = (baud >> 24) & 0xff;
      lineCoding[4] = 0; // 1 stop bit
      lineCoding[5] = 0; // no parity
      lineCoding[6] = 8; // data bits
      await this.usbDevice.controlTransferOut(
        {
          requestType: "class",
          recipient: "interface",
          request: WEBUSB_REQ_SET_LINE_CODING,
          value: 0,
          index: this.usbControlInterface ?? this.usbDataInterface,
        },
        lineCoding
      );
    } catch {
      // Optional for some CDC implementations.
    }

    try {
      await this.usbDevice.controlTransferOut(
        {
          requestType: "class",
          recipient: "interface",
          request: WEBUSB_REQ_SET_CONTROL_LINE_STATE,
          value: 0x0001, // DTR
          index: this.usbControlInterface ?? this.usbDataInterface,
        }
      );
    } catch {
      // Optional for some CDC implementations.
    }

    this.transport = "web_usb";
    this.connected = true;
    this.rxPending = [];
    this.readLoopWebUsb();
  }

  async connectBle(device) {
    if (!device) throw new Error("périphérique BLE manquant");
    this.bleDevice = device;
    this.bleDisconnectHandler = async () => {
      if (!this.connected) return;
      this.log("Connexion BLE interrompue.");
      await this.disconnect();
    };
    this.bleDevice.addEventListener("gattserverdisconnected", this.bleDisconnectHandler);

    this.bleServer = await this.bleDevice.gatt.connect();
    const service = await this.bleServer.getPrimaryService(MESHCORE_BLE_SERVICE_UUID);
    const characteristics = await service.getCharacteristics();

    this.bleRxCharacteristic = characteristics.find(
      (c) => String(c.uuid || "").toLowerCase() === MESHCORE_BLE_RX_UUID
    ) || null;
    this.bleTxCharacteristic = characteristics.find(
      (c) => String(c.uuid || "").toLowerCase() === MESHCORE_BLE_TX_UUID
    ) || null;
    if (!this.bleRxCharacteristic || !this.bleTxCharacteristic) {
      throw new Error("service BLE MeshCore détecté, mais caractéristiques RX/TX introuvables");
    }

    this.bleNotificationHandler = (event) => {
      const value = event?.target?.value;
      if (!value || value.byteLength < 1) return;
      const frame = new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
      this.handleFrame(frame);
    };
    await this.bleTxCharacteristic.startNotifications();
    this.bleTxCharacteristic.addEventListener("characteristicvaluechanged", this.bleNotificationHandler);

    this.transport = "web_ble";
    this.connected = true;
    this.rxPending = [];
  }

  // TCP companion (WiFi) via a local WebSocket<->TCP bridge.
  // The companion speaks the exact same framing as the serial interface
  // ('>'/'<' + LE16 length), so on-wire this transport behaves like serial:
  // the bridge is a dumb byte pipe and we reuse parseFrames() untouched.
  async connectTcp(companionHost, companionPort) {
    if (!companionHost) throw new Error("adresse companion manquante");
    const scheme = location.protocol === "https:" ? "wss://" : "ws://";
    const url = `${scheme}${location.host}/tcp`
      + `?host=${encodeURIComponent(companionHost)}`
      + `&port=${encodeURIComponent(companionPort)}`;
    this.log(`Connexion au pont TCP: ${url}`);

    const ws = new WebSocket(url);
    ws.binaryType = "arraybuffer";
    this.ws = ws;
    this.rxPending = [];

    const ready = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("timeout de connexion au pont")), 8000);
      this._tcpResolve = () => { clearTimeout(timer); resolve(); };
      this._tcpReject = (msg) => { clearTimeout(timer); reject(new Error(msg)); };
    });
    const settleReady = () => { this._tcpResolve?.(); this._tcpResolve = null; this._tcpReject = null; };
    const settleFail = (msg) => { this._tcpReject?.(msg); this._tcpResolve = null; this._tcpReject = null; };

    ws.addEventListener("message", (ev) => {
      if (typeof ev.data === "string") {
        // Control channel from the bridge: "ready" once the TCP dial to the
        // companion succeeds, or "error <msg>" if it fails.
        if (ev.data.startsWith("ready")) settleReady();
        else if (ev.data.startsWith("error")) settleFail(ev.data.slice(6).trim() || "erreur pont");
        return;
      }
      // Any binary frame implies the tunnel is live.
      if (this._tcpResolve) settleReady();
      this.handleTcpChunk(ev.data);
    });
    ws.addEventListener("error", () => {
      if (this._tcpReject) settleFail("connexion au pont échouée");
    });
    ws.addEventListener("close", (ev) => {
      if (this._tcpReject) { settleFail(ev.reason || "pont fermé avant établissement"); return; }
      if (!this.connected) return;
      this.log("Connexion TCP interrompue.");
      this.disconnect();
    });

    await ready;

    this.transport = "web_tcp";
    this.connected = true;
  }

  handleTcpChunk(arrayBuffer) {
    const chunk = new Uint8Array(arrayBuffer);
    if (chunk.length === 0) return;
    this.pushRxChunk(chunk);
    this.parseFrames();
  }

  async disconnect() {
    const wasConnected = this.connected;
    this.connected = false;
    this.waiters.forEach((w) => {
      clearTimeout(w.timer);
      w.reject(new Error("déconnecté"));
    });
    this.waiters = [];
    if (wasConnected && this.onDisconnected) {
      try { this.onDisconnected(); } catch {}
    }
    if (this.reader) {
      try { await this.reader.cancel(); } catch {}
      try { this.reader.releaseLock(); } catch {}
      this.reader = null;
    }
    if (this.writer) {
      try { this.writer.releaseLock(); } catch {}
      this.writer = null;
    }
    if (this.port) {
      try { await this.port.close(); } catch {}
      this.port = null;
    }
    if (this.usbDevice) {
      try {
        if (this.usbDataInterface !== null && this.usbDataInterface !== undefined) {
          await this.usbDevice.releaseInterface(this.usbDataInterface);
        }
      } catch {}
      try {
        if (
          this.usbControlInterface !== null
          && this.usbControlInterface !== undefined
          && this.usbControlInterface !== this.usbDataInterface
        ) {
          await this.usbDevice.releaseInterface(this.usbControlInterface);
        }
      } catch {}
      try { await this.usbDevice.close(); } catch {}
      this.usbDevice = null;
    }
    this.usbDataInterface = null;
    this.usbControlInterface = null;
    this.usbInEndpoint = null;
    this.usbOutEndpoint = null;
    this.usbInPacketSize = WEBUSB_DEFAULT_PACKET_SIZE;
    this.usbOutPacketSize = WEBUSB_DEFAULT_PACKET_SIZE;
    if (this.bleTxCharacteristic && this.bleNotificationHandler) {
      try {
        this.bleTxCharacteristic.removeEventListener("characteristicvaluechanged", this.bleNotificationHandler);
      } catch {}
    }
    if (this.bleTxCharacteristic) {
      try { await this.bleTxCharacteristic.stopNotifications(); } catch {}
    }
    this.bleNotificationHandler = null;
    this.bleTxCharacteristic = null;
    this.bleRxCharacteristic = null;
    if (this.bleDevice && this.bleDisconnectHandler) {
      try {
        this.bleDevice.removeEventListener("gattserverdisconnected", this.bleDisconnectHandler);
      } catch {}
    }
    this.bleDisconnectHandler = null;
    if (this.bleServer) {
      try { this.bleServer.disconnect(); } catch {}
      this.bleServer = null;
    } else if (this.bleDevice?.gatt?.connected) {
      try { this.bleDevice.gatt.disconnect(); } catch {}
    }
    this.bleDevice = null;
    if (this.ws) {
      try { this.ws.close(); } catch {}
      this.ws = null;
    }
    this._tcpResolve = null;
    this._tcpReject = null;
    this.transport = null;
    this.writeChain = Promise.resolve();
  }

  async readLoopSerial() {
    while (this.connected && this.reader) {
      let res;
      try {
        res = await this.reader.read();
      } catch (e) {
        if (this.connected) this.log(`RX error: ${e.message}`);
        break;
      }
      if (!res || res.done) break;
      if (!res.value || res.value.length === 0) continue;
      this.pushRxChunk(res.value);
      this.parseFrames();
    }
    if (this.connected) {
      this.log("Connexion série interrompue.");
      await this.disconnect();
    }
  }

  async readLoopWebUsb() {
    while (this.connected && this.usbDevice && this.usbInEndpoint !== null) {
      let res;
      try {
        res = await this.usbDevice.transferIn(this.usbInEndpoint, this.usbInPacketSize);
      } catch (e) {
        if (this.connected) this.log(`USB RX error: ${e.message}`);
        break;
      }
      if (!res) continue;
      if (res.status === "stall") {
        try { await this.usbDevice.clearHalt("in", this.usbInEndpoint); } catch {}
        continue;
      }
      if (res.status !== "ok" || !res.data || res.data.byteLength === 0) continue;

      const chunk = new Uint8Array(res.data.buffer, res.data.byteOffset, res.data.byteLength);
      this.pushRxChunk(chunk);
      this.parseFrames();
    }
    if (this.connected) {
      this.log("Connexion USB interrompue.");
      await this.disconnect();
    }
  }

  pushRxChunk(chunk) {
    for (const b of chunk) this.rxPending.push(b);
  }

  parseFrames() {
    while (true) {
      const start = this.rxPending.indexOf(0x3e);
      if (start < 0) {
        if (this.rxPending.length > 2048) this.rxPending = [];
        return;
      }
      if (start > 0) this.rxPending.splice(0, start);
      if (this.rxPending.length < 3) return;
      const frameSize = this.rxPending[1] | (this.rxPending[2] << 8);
      if (frameSize <= 0 || frameSize > 300) {
        this.rxPending.shift();
        continue;
      }
      if (this.rxPending.length < 3 + frameSize) return;
      const frame = this.rxPending.slice(3, 3 + frameSize);
      this.rxPending.splice(0, 3 + frameSize);
      this.handleFrame(new Uint8Array(frame));
    }
  }

  handleFrame(frame) {
    if (!frame || frame.length === 0) return;
    const packetType = frame[0];
    switch (packetType) {
      case PACKET_TYPE.OK:
        this.emit("ok", {});
        break;
      case PACKET_TYPE.ERROR:
        this.emit("error", { error_code: frame.length > 1 ? frame[1] : null });
        break;
      case PACKET_TYPE.CONTACT_START:
        this.contactsScanTmp = {};
        this.emit("contacts_start", { count: frame.length >= 5 ? parseU32LE(frame, 1) : 0 });
        break;
      case PACKET_TYPE.CONTACT: {
        const contact = this.parseContact(frame);
        if (contact?.public_key) this.contactsScanTmp[contact.public_key] = contact;
        this.emit("contact", contact);
        break;
      }
      case PACKET_TYPE.CONTACT_END: {
        const payload = {
          lastmod: frame.length >= 5 ? parseU32LE(frame, 1) : 0,
          contacts: { ...this.contactsScanTmp },
        };
        this.contactsByKey = { ...payload.contacts };
        this.emit("contacts_end", payload);
        break;
      }
      case PACKET_TYPE.SELF_INFO:
        this.emit("self_info", this.parseSelfInfo(frame));
        break;
      case PACKET_TYPE.DEVICE_INFO:
        this.emit("device_info", this.parseDeviceInfo(frame));
        break;
      case PACKET_TYPE.MSG_SENT:
        this.emit("msg_sent", this.parseMsgSent(frame));
        break;
      case PACKET_TYPE.CONTACT_MSG_RECV:
      case PACKET_TYPE.CONTACT_MSG_RECV_V3: {
        const msg = this.parseContactMsg(frame, packetType === PACKET_TYPE.CONTACT_MSG_RECV_V3);
        if (msg && msg.txt_type === 1) {
          this.messageQueue.push(msg);
          if (this.messageQueue.length > this.maxMessageQueue) {
            this.messageQueue.splice(0, this.messageQueue.length - this.maxMessageQueue);
          }
        }
        this.emit("contact_msg_recv", msg);
        break;
      }
      case PACKET_TYPE.CUSTOM_VARS: {
        // "name:value,name:value" - sensor settings, plus receive-path
        // settings (rxps, rxps_level, fem_rxgain) on firmwares that expose them.
        const vars = {};
        for (const item of textDecoder.decode(frame.slice(1)).split(",")) {
          const sep = item.indexOf(":");
          if (sep > 0) vars[item.slice(0, sep).trim()] = item.slice(sep + 1).trim();
        }
        this.emit("custom_vars", { vars });
        break;
      }
      case PACKET_TYPE.TUNING_PARAMS:
        this.emit("tuning_params", {
          rx_delay_base: frame.length >= 9 ? parseU32LE(frame, 1) / 1000.0 : null,
          airtime_factor: frame.length >= 9 ? parseU32LE(frame, 5) / 1000.0 : null,
        });
        break;
      case PACKET_TYPE.CURR_TIME:
        this.emit("curr_time", { epoch: frame.length >= 5 ? parseU32LE(frame, 1) : 0 });
        break;
      case PACKET_TYPE.NO_MORE_MSGS:
        this.emit("no_more_msgs", {});
        break;
      case PACKET_TYPE.MESSAGES_WAITING:
        this.emit("messages_waiting", {});
        break;
      case PACKET_TYPE.LOGIN_SUCCESS:
        this.emit("login_success", this.parseLoginSuccess(frame));
        break;
      case PACKET_TYPE.LOGIN_FAILED:
        this.emit("login_failed", this.parseLoginFailed(frame));
        break;
      case PACKET_TYPE.BINARY_RESPONSE:
      {
        const bin = this.parseBinaryResponse(frame);
        this.binaryQueue.push(bin);
        if (this.binaryQueue.length > this.maxBinaryQueue) {
          this.binaryQueue.splice(0, this.binaryQueue.length - this.maxBinaryQueue);
        }
        this.emit("binary_response", bin);
        break;
      }
      default:
        this.emit("raw", { packet_type: packetType, data_hex: bytesToHex(frame) });
        break;
    }
  }

  parseSelfInfo(frame) {
    const payload = {
      public_key: "",
      name: "",
      radio_freq: null,
      radio_bw: null,
      radio_sf: null,
      radio_cr: null,
    };
    if (frame.length < 36) return payload;
    payload.public_key = bytesToHex(frame.slice(4, 36));
    if (frame.length >= 58) {
      payload.radio_freq = parseU32LE(frame, 48) / 1000.0;
      payload.radio_bw = parseU32LE(frame, 52) / 1000.0;
      payload.radio_sf = frame[56];
      payload.radio_cr = frame[57];
      payload.name = textDecoder.decode(frame.slice(58)).replace(/\0/g, "");
    } else if (frame.length > 55) {
      payload.name = textDecoder.decode(frame.slice(55)).replace(/\0/g, "");
    }
    return payload;
  }

  parseDeviceInfo(frame) {
    const payload = { fw_ver: frame.length > 1 ? frame[1] : null };
    return payload;
  }

  parseMsgSent(frame) {
    if (frame.length < 10) {
      return { type: null, expected_ack: "", suggested_timeout: 0 };
    }
    return {
      type: frame[1],
      expected_ack: bytesToHex(frame.slice(2, 6)),
      suggested_timeout: parseU32LE(frame, 6),
    };
  }

  parseContact(frame) {
    // Packet: type(1) + pub(32) + ctype(1) + flags(1) + out_path_len(i8) + out_path(64)
    //         + adv_name(32) + last_advert(4) + lat(4) + lon(4) + lastmod(4)
    if (!frame || frame.length < 148) {
      return { public_key: "" };
    }
    // out_path_len est un uint8_t cote firmware, avec 0xFF (= OUT_PATH_UNKNOWN)
    // comme sentinelle "aucun chemin connu". On garde la valeur brute : la lire
    // en signe donnait -1, valeur impossible a renvoyer telle quelle dans un
    // CMD_ADD_UPDATE_CONTACT.
    const outPathLen = frame[35] & 0xff;
    const outPathBytes = frame.slice(36, 100);
    // Le chemin utile est delimite par sauts x taille_de_hash, PAS par
    // out_path_len lui-meme (champ packe) ni par un remplissage de zeros : un
    // hash de saut peut legitimement valoir 0x00.
    const usedLen = outPathLen === OUT_PATH_UNKNOWN
      ? 0
      : Math.min(pathByteLen(outPathLen), MAX_PATH_SIZE);
    return {
      public_key: bytesToHex(frame.slice(1, 33)),
      type: frame[33],
      flags: frame[34],
      out_path_len: outPathLen,
      out_path_hops: outPathLen === OUT_PATH_UNKNOWN ? -1 : pathHopCount(outPathLen),
      out_path_hash_size: outPathLen === OUT_PATH_UNKNOWN ? 0 : pathHashSize(outPathLen),
      out_path: bytesToHex(outPathBytes.slice(0, usedLen)),
      out_path_full: bytesToHex(outPathBytes),
      adv_name: textDecoder.decode(frame.slice(100, 132)).replace(/\0/g, ""),
      last_advert: parseU32LE(frame, 132),
      adv_lat: (parseU32LE(frame, 136) | 0) / 1e6,
      adv_lon: (parseU32LE(frame, 140) | 0) / 1e6,
      lastmod: parseU32LE(frame, 144),
    };
  }

  parseBinaryResponse(frame) {
    // Packet: 0x8c, reserved(1), tag(4), data...
    if (!frame || frame.length < 6) {
      return { tag: "", data_hex: "", data_bytes: new Uint8Array() };
    }
    const tag = bytesToHex(frame.slice(2, 6));
    const dataBytes = frame.slice(6);
    return {
      tag,
      data_hex: bytesToHex(dataBytes),
      data_bytes: dataBytes,
      text: textDecoder.decode(dataBytes).replace(/\0+$/g, ""),
    };
  }

  parseLoginSuccess(frame) {
    // Packet: 0x85, perms(1), pubkey_prefix(6)
    const payload = {
      permissions: frame.length > 1 ? frame[1] : 0,
      pubkey_prefix: "",
      is_admin: false,
    };
    if (frame.length >= 8) {
      payload.pubkey_prefix = bytesToHex(frame.slice(2, 8));
    }
    payload.is_admin = (payload.permissions & 0x01) === 0x01;
    return payload;
  }

  parseLoginFailed(frame) {
    // Packet: 0x86, reason?(1), pubkey_prefix?(6)
    const payload = {
      reason_code: frame.length > 1 ? frame[1] : null,
      pubkey_prefix: "",
    };
    if (frame.length >= 8) {
      payload.pubkey_prefix = bytesToHex(frame.slice(2, 8));
    }
    return payload;
  }

  parseContactMsg(frame, withSnr) {
    let offset = 1;
    const msg = {
      pubkey_prefix: "",
      path_len: 0,
      txt_type: 0,
      sender_timestamp: 0,
      text: "",
    };
    if (withSnr) {
      offset += 3; // snr + reserved
    }
    if (frame.length < offset + 12) return msg;
    msg.pubkey_prefix = bytesToHex(frame.slice(offset, offset + 6));
    offset += 6;
    msg.path_len = frame[offset] || 0;
    offset += 1;
    msg.txt_type = frame[offset] || 0;
    offset += 1;
    msg.sender_timestamp = parseU32LE(frame, offset);
    offset += 4;
    if (msg.txt_type === 2) offset += 4; // signature
    if (offset < frame.length) {
      msg.text = textDecoder.decode(frame.slice(offset));
    }
    return msg;
  }

  emit(type, payload) {
    if (this.onEvent) {
      try { this.onEvent(type, payload); } catch {}
    }
    const resolved = [];
    for (const waiter of this.waiters) {
      if (!waiter.types.has(type)) continue;
      if (waiter.predicate && !waiter.predicate(payload, type)) continue;
      clearTimeout(waiter.timer);
      waiter.resolve({ type, payload });
      resolved.push(waiter);
    }
    if (resolved.length > 0) {
      this.waiters = this.waiters.filter((w) => !resolved.includes(w));
    }
  }

  waitForEvent(types, predicate = null, timeoutMs = 5000) {
    const typeSet = new Set(Array.isArray(types) ? types : [types]);
    let waiter = null;
    const promise = new Promise((resolve, reject) => {
      waiter = {
        types: typeSet,
        predicate,
        resolve,
        reject,
        timer: setTimeout(() => {
          this.waiters = this.waiters.filter((w) => w !== waiter);
          reject(new Error(`timeout waiting events: ${Array.from(typeSet).join(",")}`));
        }, timeoutMs),
      };
      this.waiters.push(waiter);
    });
    // Retire l'attente sans la rejeter : pour l'appelant qui renonce avant
    // d'avoir pu émettre sa requête (voir sendCommand).
    promise.cancel = () => {
      clearTimeout(waiter.timer);
      this.waiters = this.waiters.filter((w) => w !== waiter);
    };
    return promise;
  }

  async sendFrame(payload) {
    if (!this.connected) {
      throw new Error("non connecté");
    }
    if (!(payload instanceof Uint8Array)) {
      payload = new Uint8Array(payload);
    }
    if (this.transport === "web_ble") {
      await this.writeRaw(payload);
      return;
    }
    const frame = new Uint8Array(3 + payload.length);
    frame[0] = 0x3c;
    frame[1] = payload.length & 0xff;
    frame[2] = (payload.length >> 8) & 0xff;
    frame.set(payload, 3);
    await this.writeRaw(frame);
  }

  async writeRaw(bytes) {
    if (this.bleRxCharacteristic) {
      return this.enqueueWrite(async () => {
        if (
          this.bleRxCharacteristic.properties?.writeWithoutResponse
          && typeof this.bleRxCharacteristic.writeValueWithoutResponse === "function"
        ) {
          await this.bleRxCharacteristic.writeValueWithoutResponse(bytes);
          return;
        }
        if (
          this.bleRxCharacteristic.properties?.write
          && typeof this.bleRxCharacteristic.writeValueWithResponse === "function"
        ) {
          await this.bleRxCharacteristic.writeValueWithResponse(bytes);
          return;
        }
        await this.bleRxCharacteristic.writeValue(bytes);
      });
    }
    if (this.writer) {
      await this.writer.write(bytes);
      return;
    }
    if (this.usbDevice && this.usbOutEndpoint !== null) {
      let offset = 0;
      while (offset < bytes.length) {
        const end = Math.min(bytes.length, offset + this.usbOutPacketSize);
        const chunk = bytes.slice(offset, end);
        const res = await this.usbDevice.transferOut(this.usbOutEndpoint, chunk);
        if (!res || res.status !== "ok") {
          throw new Error(`usb transferOut status=${res?.status || "unknown"}`);
        }
        offset = end;
      }
      return;
    }
    if (this.ws) {
      if (this.ws.readyState !== WebSocket.OPEN) throw new Error("pont TCP non ouvert");
      this.ws.send(bytes);
      return;
    }
    throw new Error("transport écriture indisponible");
  }

  enqueueWrite(task) {
    const next = this.writeChain.catch(() => {}).then(task);
    this.writeChain = next.catch(() => {});
    return next;
  }

  async sendCommand(payload, expectedTypes = [], predicate = null, timeoutMs = 5000) {
    const wantsReply = Array.isArray(expectedTypes) ? expectedTypes.length > 0 : Boolean(expectedTypes);
    const waiter = wantsReply ? this.waitForEvent(expectedTypes, predicate, timeoutMs) : null;
    try {
      await this.sendFrame(payload);
    } catch (e) {
      // L'attente est armée avant l'envoi (la réponse peut précéder le retour
      // de l'écriture) : si l'envoi échoue, elle restait en place jusqu'à son
      // timeout, puis rejetait sans personne pour l'écouter.
      waiter?.cancel();
      throw e;
    }
    if (!waiter) return null;
    return waiter;
  }

  async sendAppStart(timeoutMs = null) {
    const appName = textEncoder.encode("mccli-web");
    const payload = new Uint8Array(8 + appName.length);
    payload[0] = 0x01;
    payload[1] = 0x01;
    payload.set(appName, 8);
    const waitMs = timeoutMs ?? (this.transport === "web_ble" ? 12000 : 5000);
    return this.sendCommand(payload, ["self_info", "ok", "error"], null, waitMs);
  }

  async sendDeviceQuery(timeoutMs = null) {
    const waitMs = timeoutMs ?? (this.transport === "web_ble" ? 10000 : 5000);
    return this.sendCommand(Uint8Array.of(0x16, 0x03), ["device_info", "error"], null, waitMs);
  }

  // Purge le chemin direct memorise vers un contact : le prochain envoi repart
  // en flood. Indispensable apres un reboot/reflash de la cible, ou son ancien
  // out_path renvoie dans le vide.
  async resetPath(targetFullKeyHex, timeoutMs = 3000) {
    const full = this.normalizeTargetFullKey(targetFullKeyHex);
    const payload = concatBytes(Uint8Array.of(CMD_RESET_PATH), hexToBytes(full));
    try {
      const evt = await this.sendCommand(payload, ["ok", "error"], null, timeoutMs);
      if (!evt || evt.type === "error") {
        const code = evt?.payload?.error_code;
        return { ok: false, error: `reset path refuse${code !== undefined ? ` (code=${code})` : ""}` };
      }
      return { ok: true };
    } catch (e) {
      return { ok: false, error: e?.message || "timeout reset path" };
    }
  }

  // Impose le chemin de sortie memorise pour un contact (0 = direct sans relais,
  // OUT_PATH_UNKNOWN = flood au prochain envoi).
  //
  // Il n'existe pas de commande "set path" dans le protocole companion :
  // CMD_ADD_UPDATE_CONTACT reecrit l'enregistrement ENTIER. updateContactFromFrame()
  // relit sans condition type, flags, out_path_len, out_path[64], name[32] et
  // last_advert (soit 136 octets minimum), puis lat/lon si la trame fait >= 144.
  // On renvoie donc le contact tel qu'on l'a lu, en ne changeant que le chemin ;
  // omettre un champ l'ecraserait avec des zeros. lastmod est volontairement
  // absent : le noeud horodate lui-meme la modification.
  async setContactOutPath(contact, outPathLen, outPathBytes = new Uint8Array(), timeoutMs = 3000) {
    const full = this.normalizeTargetFullKey(contact?.public_key || "");
    const len = Number(outPathLen);
    if (!isValidPathLen(len)) {
      return { ok: false, error: `out_path_len invalide (${outPathLen})` };
    }
    const byteLen = len === OUT_PATH_UNKNOWN ? 0 : pathByteLen(len);
    const path = new Uint8Array(MAX_PATH_SIZE);
    if (byteLen > 0) {
      path.set(outPathBytes.subarray(0, byteLen));
    }
    const name = new Uint8Array(32);
    name.set(textEncoder.encode(String(contact?.adv_name || "")).subarray(0, 32));

    const payload = concatBytes(
      Uint8Array.of(CMD_ADD_UPDATE_CONTACT),
      hexToBytes(full),
      Uint8Array.of(Number(contact?.type) & 0xff, Number(contact?.flags) & 0xff, len & 0xff),
      path,
      name,
      u32ToBytesLE(Number(contact?.last_advert) || 0),
      u32ToBytesLE(Math.round((Number(contact?.adv_lat) || 0) * 1e6)),
      u32ToBytesLE(Math.round((Number(contact?.adv_lon) || 0) * 1e6))
    );
    try {
      const evt = await this.sendCommand(payload, ["ok", "error"], null, timeoutMs);
      if (!evt || evt.type === "error") {
        const code = evt?.payload?.error_code;
        return { ok: false, error: `mise a jour contact refusee${code !== undefined ? ` (code=${code})` : ""}` };
      }
      // Garde le cache local coherent : resolveTargetFullKeyForBinary() et
      // l'affichage du chemin relisent contactsByKey sans requete radio.
      const cached = this.contactsByKey[full];
      if (cached) {
        cached.out_path_len = len & 0xff;
        cached.out_path_hops = len === OUT_PATH_UNKNOWN ? -1 : pathHopCount(len);
        cached.out_path_hash_size = len === OUT_PATH_UNKNOWN ? 0 : pathHashSize(len);
        cached.out_path = bytesToHex(path.subarray(0, byteLen));
      }
      return { ok: true };
    } catch (e) {
      return { ok: false, error: e?.message || "timeout mise a jour contact" };
    }
  }

  async getDeviceTime(timeoutMs = 3000) {
    try {
      const evt = await this.sendCommand(
        Uint8Array.of(CMD_GET_DEVICE_TIME),
        ["curr_time", "error"],
        null,
        timeoutMs
      );
      if (!evt || evt.type === "error") return null;
      const epoch = Number(evt.payload?.epoch || 0);
      return epoch > 0 ? epoch : null;
    } catch {
      return null;
    }
  }

  // Le firmware n'accepte que l'avance (secs >= sa propre horloge), un recul est
  // refuse par ERR_CODE_ILLEGAL_ARG.
  async setDeviceTime(epochSecs, timeoutMs = 3000) {
    const payload = concatBytes(Uint8Array.of(CMD_SET_DEVICE_TIME), u32ToBytesLE(epochSecs));
    try {
      const evt = await this.sendCommand(payload, ["ok", "error"], null, timeoutMs);
      if (!evt || evt.type === "error") {
        const code = evt?.payload?.error_code;
        return { ok: false, error: `set time refuse${code !== undefined ? ` (code=${code})` : ""}` };
      }
      return { ok: true };
    } catch (e) {
      return { ok: false, error: e?.message || "timeout set device time" };
    }
  }

  async getTuningParams(timeoutMs = 3000) {
    const evt = await this.sendCommand(
      Uint8Array.of(CMD_GET_TUNING_PARAMS),
      ["tuning_params", "error"],
      null,
      timeoutMs
    );
    if (!evt || evt.type === "error") {
      return null; // firmware companion trop ancien ou commande refusée
    }
    const rx = Number(evt.payload?.rx_delay_base);
    const af = Number(evt.payload?.airtime_factor);
    if (!Number.isFinite(rx) || !Number.isFinite(af)) return null;
    return { rx_delay_base: rx, airtime_factor: af };
  }

  async setTuningParams(rxDelayBase, airtimeFactor, timeoutMs = 3000) {
    const rx = Math.round(Math.max(0, Number(rxDelayBase) || 0) * 1000);
    const af = Math.round(Math.max(0, Number(airtimeFactor) || 0) * 1000);
    const payload = concatBytes(
      Uint8Array.of(CMD_SET_TUNING_PARAMS),
      u32ToBytesLE(rx),
      u32ToBytesLE(af)
    );
    const evt = await this.sendCommand(payload, ["ok", "error"], null, timeoutMs);
    if (!evt || evt.type === "error") {
      const code = evt?.payload?.error_code;
      return { ok: false, error: `set tuning error${code !== undefined ? ` (code=${code})` : ""}` };
    }
    return { ok: true };
  }

  // Companion custom vars, or null on a firmware that refuses the command.
  async getCustomVars(timeoutMs = 3000) {
    const evt = await this.sendCommand(
      Uint8Array.of(CMD_GET_CUSTOM_VARS),
      ["custom_vars", "error"],
      null,
      timeoutMs
    );
    if (!evt || evt.type === "error") return null;
    return evt.payload?.vars || {};
  }

  async setCustomVar(name, value, timeoutMs = 3000) {
    const payload = concatBytes(Uint8Array.of(CMD_SET_CUSTOM_VAR), textEncoder.encode(`${name}:${value}`));
    const evt = await this.sendCommand(payload, ["ok", "error"], null, timeoutMs);
    if (!evt || evt.type === "error") {
      const code = evt?.payload?.error_code;
      return { ok: false, error: `set ${name} error${code !== undefined ? ` (code=${code})` : ""}` };
    }
    return { ok: true };
  }

  async setLocalRadioParams(freqMhz, bwKhz, sf, cr, repeat = 0) {
    const norm = normalizeRadioPreset({ freq: freqMhz, bw: bwKhz, sf, cr });
    if (!norm) {
      return { ok: false, error: "paramètres radio invalides" };
    }
    const freqKhz = Math.round(norm.freq * 1000.0);
    const bwHz = Math.round(norm.bw * 1000.0);
    const payload = concatBytes(
      Uint8Array.of(CMD_SET_RADIO_PARAMS),
      u32ToBytesLE(freqKhz),
      u32ToBytesLE(bwHz),
      Uint8Array.of(norm.sf & 0xff, norm.cr & 0xff, repeat ? 1 : 0)
    );
    const evt = await this.sendCommand(payload, ["ok", "error"], null, 5000);
    if (!evt || evt.type === "error") {
      const code = evt?.payload?.error_code;
      return { ok: false, error: `set radio error${code !== undefined ? ` (code=${code})` : ""}` };
    }
    return { ok: true };
  }

  normalizeTargetPrefix(targetHex) {
    const clean = normalizeHex(targetHex);
    if (clean.length < 12) {
      throw new Error("pubkey cible invalide (minimum 12 caractères hex)");
    }
    return clean.slice(0, 12);
  }

  normalizeTargetFullKey(targetHex) {
    const clean = normalizeHex(targetHex);
    if (clean.length < 64) {
      throw new Error("clé publique complète requise (64 hex)");
    }
    return clean.slice(0, 64);
  }

  async requestContacts(timeoutMs = 10000) {
    const startPromise = this.waitForEvent(["contacts_start", "error"], null, timeoutMs);
    await this.sendFrame(Uint8Array.of(0x04));
    const startEvt = await startPromise;
    if (!startEvt || startEvt.type === "error") {
      const code = startEvt?.payload?.error_code;
      throw new Error(`get contacts error${code !== undefined ? ` (code=${code})` : ""}`);
    }
    // Scale timeout by contact count: 200ms/contact minimum for BLE, with 3s buffer
    const count = startEvt.payload.count || 0;
    const endTimeoutMs = Math.max(timeoutMs, count * 200 + 3000);
    const evt = await this.waitForEvent(["contacts_end", "error"], null, endTimeoutMs);
    if (!evt || evt.type === "error") {
      const code = evt?.payload?.error_code;
      throw new Error(`get contacts error${code !== undefined ? ` (code=${code})` : ""}`);
    }
    return evt.payload.contacts || {};
  }

  async resolveTargetFullKeyForBinary(targetHex) {
    const clean = normalizeHex(targetHex);
    if (clean.length >= 64) {
      return clean.slice(0, 64);
    }
    if (clean.length < 12) {
      return null;
    }
    const prefix = clean.slice(0, 12);

    const resolveFromMap = (map) => {
      const keys = Object.keys(map || {}).filter((k) => k.startsWith(prefix));
      if (keys.length === 1) return keys[0];
      if (keys.length > 1) {
        throw new Error(`préfixe ambigu (${keys.length} contacts)`);
      }
      return null;
    };

    let full = resolveFromMap(this.contactsByKey);
    if (full) return full;

    try {
      const contacts = await this.requestContacts();
      full = resolveFromMap(contacts);
      if (full) return full;
    } catch {
      // ignore and fallback
    }
    return null;
  }

  buildBinaryReqPayload(targetFullKeyHex, requestType, dataBody = new Uint8Array()) {
    const full = this.normalizeTargetFullKey(targetFullKeyHex);
    const dst = hexToBytes(full);
    const req = Uint8Array.of(requestType & 0xff);
    return concatBytes(Uint8Array.of(0x32), dst, req, dataBody);
  }

  async sendBinaryReqCustom(targetFullKeyHex, requestType, dataBody = new Uint8Array(), waitReply = true, timeoutMs = 0, minTimeoutMs = 200) {
    const payload = this.buildBinaryReqPayload(targetFullKeyHex, requestType, dataBody);
    let sentEvt = null;
    try {
      sentEvt = await this.sendCommand(payload, ["msg_sent", "error"], null, 5000);
    } catch (e) {
      return { replyText: null, error: e?.message || "timeout waiting send ack" };
    }
    if (!sentEvt || sentEvt.type === "error") {
      const code = sentEvt?.payload?.error_code;
      return { replyText: null, error: `send error${code !== undefined ? ` (code=${code})` : ""}` };
    }
    const routeFlood = Number(sentEvt.payload?.type) === 1;
    if (!waitReply) {
      return { replyText: "", error: null, routeFlood };
    }

    const tag = String(sentEvt.payload?.expected_ack || "");
    const suggested = Number(sentEvt.payload?.suggested_timeout || 4000);
    const computed = Math.max(minTimeoutMs, Math.round((suggested / 800) * 1000));
    // Un timeout explicite est un plancher fonctionnel, pas un remplacement de
    // l'estimation de route du companion. Sur un chemin flood/multihop, cette
    // estimation peut légitimement dépasser les 8 s historiques.
    const waitMs = timeoutMs > 0 ? Math.max(timeoutMs, computed) : computed;

    const queued = this.popQueuedBinary(tag);
    if (queued) {
      const text = String(queued.text || "").replace(/\0+$/g, "");
      return { replyText: text, error: null, routeFlood };
    }

    let responseEvt = null;
    try {
      responseEvt = await this.waitForEvent(
        "binary_response",
        (payload) => payload && payload.tag === tag,
        waitMs
      );
    } catch {
      responseEvt = null;
    }
    if (!responseEvt) {
      return {
        replyText: null,
        error: `timeout waiting binary reply`,
        routeFlood,
        suggestedTimeoutMs: suggested,
        waitMs,
      };
    }
    const text = String(responseEvt.payload?.text || "").replace(/\0+$/g, "");
    return {
      replyText: text,
      error: null,
      routeFlood,
      suggestedTimeoutMs: suggested,
      waitMs,
    };
  }

  async sendOtaBinaryCmd(targetFullKeyHex, opcode, payload = new Uint8Array(), waitReply = true, timeoutMs = 0, minTimeoutMs = 200) {
    const body = concatBytes(Uint8Array.of(opcode & 0xff), payload);
    return this.sendBinaryReqCustom(
      targetFullKeyHex,
      OTA_BINARY_REQ_TYPE,
      body,
      waitReply,
      timeoutMs,
      minTimeoutMs
    );
  }

  async sendLogin(targetFullKeyHex, password) {
    const full = this.normalizeTargetFullKey(targetFullKeyHex);
    const dst = hexToBytes(full);
    const pwd = textEncoder.encode(String(password || ""));
    const payload = concatBytes(Uint8Array.of(0x1a), dst, pwd);

    const sentEvt = await this.sendCommand(payload, ["msg_sent", "error"], null, 5000);
    if (!sentEvt || sentEvt.type === "error") {
      const code = sentEvt?.payload?.error_code;
      return { ok: false, error: `send login error${code !== undefined ? ` (code=${code})` : ""}` };
    }

    const expectedPrefix = full.slice(0, 12);
    const suggested = Number(sentEvt.payload?.suggested_timeout || 8000);
    // Plancher aligne sur celui des reponses CLI : 5 s ne couvrent pas un login
    // flood/multihop, et un abandon premature est indiscernable d'un refus.
    const waitMs = Math.max(8000, Math.round(((suggested / 800) * 1.5) * 1000));

    let evt = null;
    try {
      evt = await this.waitForEvent(
        ["login_success", "login_failed", "error"],
        (payload, type) => {
          if (type === "error") return true;
          const pfx = String(payload?.pubkey_prefix || "").toLowerCase();
          return pfx === expectedPrefix;
        },
        waitMs
      );
    } catch {
      evt = null;
    }
    if (!evt) {
      return { ok: false, error: "timeout waiting login response" };
    }
    if (evt.type === "login_success") {
      return {
        ok: true,
        is_admin: Boolean(evt.payload?.is_admin),
        permissions: Number(evt.payload?.permissions || 0),
      };
    }
    if (evt.type === "login_failed") {
      const reason = evt.payload?.reason_code;
      return { ok: false, error: `login failed${reason !== null && reason !== undefined ? ` (reason=${reason})` : ""}` };
    }
    return { ok: false, error: "login error" };
  }

  // Horodatage des commandes CLI. La reference anti-rejeu cote repeteur est la
  // RTC DU NOEUD client : login (BaseChatMesh::sendLogin) et requetes binaires
  // sont horodates par le firmware avec getCurrentTimeUnique(), et le repeteur
  // jette EN SILENCE tout sender_timestamp <= client->last_timestamp (et repond
  // vide sur l'egalite, cas is_retry). Un firmware companion recent reecrit ce
  // champ avec sa propre RTC, mais pas les plus anciens : y mettre l'heure du
  // navigateur rend alors la cible muette, indiscernable d'une commande perdue.
  // On envoie donc l'heure du noeud (offset mesure a la connexion), strictement
  // croissante pour ne jamais retomber sur le cas is_retry.
  nextCliTimestamp() {
    let ts = Math.floor(Date.now() / 1000) + this.nodeClockOffsetSecs;
    if (ts <= this.lastCliTimestamp) ts = this.lastCliTimestamp + 1;
    this.lastCliTimestamp = ts;
    return ts;
  }

  buildSendCmdPayload(targetHex, commandText) {
    const prefix = this.normalizeTargetPrefix(targetHex);
    const dst = hexToBytes(prefix);
    const ts = u32ToBytesLE(this.nextCliTimestamp());
    const cmdBytes = textEncoder.encode(commandText);
    const payload = new Uint8Array(3 + 4 + 6 + cmdBytes.length);
    payload[0] = 0x02;
    payload[1] = 0x01;
    payload[2] = 0x00;
    payload.set(ts, 3);
    payload.set(dst, 7);
    payload.set(cmdBytes, 13);
    return payload;
  }

  async sendMeshCmd(targetHex, commandText, waitMsgSent = true) {
    const payload = this.buildSendCmdPayload(targetHex, commandText);
    if (!waitMsgSent) {
      await this.sendFrame(payload);
      return { type: "ok", payload: {} };
    }
    return this.sendCommand(payload, ["msg_sent", "error"], null, 5000);
  }

  popQueuedReply(pubkeyPrefix, token) {
    for (let i = 0; i < this.messageQueue.length; i += 1) {
      const msg = this.messageQueue[i];
      if (!msg || msg.pubkey_prefix !== pubkeyPrefix) continue;
      if (!String(msg.text || "").startsWith(token)) continue;
      this.messageQueue.splice(i, 1);
      return String(msg.text || "").slice(token.length);
    }
    return null;
  }

  popQueuedBinary(tag) {
    for (let i = 0; i < this.binaryQueue.length; i += 1) {
      const item = this.binaryQueue[i];
      if (!item || item.tag !== tag) continue;
      this.binaryQueue.splice(i, 1);
      return item;
    }
    return null;
  }

  purgeTokenReplies(pubkeyPrefix, token) {
    this.messageQueue = this.messageQueue.filter((msg) => {
      if (!msg || msg.pubkey_prefix !== pubkeyPrefix) return true;
      return !String(msg.text || "").startsWith(token);
    });
  }

  popLatestOffsetError(pubkeyPrefix) {
    const kept = [];
    let latest = null;
    for (const msg of this.messageQueue) {
      if (!msg || msg.pubkey_prefix !== pubkeyPrefix) {
        kept.push(msg);
        continue;
      }
      const offErr = parseOtaOffsetError(msg.text);
      if (!offErr) {
        kept.push(msg);
        continue;
      }
      if (!latest || offErr.expected >= latest.expected) {
        latest = { ...offErr, raw: msg.text };
      }
    }
    this.messageQueue = kept;
    return latest;
  }

  async waitRepeaterReply(targetHex, token, timeoutMs) {
    const pubkeyPrefix = this.normalizeTargetPrefix(targetHex);
    const tEnd = Date.now() + timeoutMs;

    const queued = this.popQueuedReply(pubkeyPrefix, token);
    if (queued !== null) return queued;

    while (Date.now() < tEnd) {
      const timeoutLeft = Math.max(120, Math.min(900, tEnd - Date.now()));
      let evt = null;
      try {
        evt = await this.sendCommand(
          Uint8Array.of(0x0a),
          ["contact_msg_recv", "no_more_msgs", "error"],
          null,
          timeoutLeft
        );
      } catch {
        evt = null;
      }

      if (evt && evt.type === "contact_msg_recv") {
        const msg = evt.payload || {};
        if (msg.pubkey_prefix === pubkeyPrefix && String(msg.text || "").startsWith(token)) {
          return String(msg.text || "").slice(token.length);
        }
      } else if (evt && evt.type === "no_more_msgs") {
        await sleep(70);
      } else if (evt && evt.type === "error") {
        await sleep(90);
      } else {
        await sleep(70);
      }

      const queuedAgain = this.popQueuedReply(pubkeyPrefix, token);
      if (queuedAgain !== null) return queuedAgain;
    }
    return null;
  }

  // Tag chaque commande CLI d'un jeton hexa que la cible réfléchit en tête de sa
  // réponse, ce qui permet d'apparier une réponse tardive à sa requête.
  //
  // La longueur du jeton n'est PAS libre : le firmware historique ne reconnaît le
  // préfixe qu'à la position fixe command[2] == '|', donc un jeton de 4 chiffres
  // laisse la commande entière non reconnue ("0001|tempradio ..."), sans réponse
  // porteuse du jeton — côté client, indiscernable d'une commande jamais arrivée.
  // Deux chiffres, c'est le seul format que comprennent à la fois l'ancien
  // firmware (celui qu'on est justement en train de mettre à jour) et le nouveau.
  nextCliToken() {
    const token = `${this.seq.toString(16).padStart(CLI_TOKEN_HEX_LEN, "0")}|`;
    this.seq = (this.seq + 1) & CLI_TOKEN_MASK;
    return token;
  }

  async sendRepeaterCmdAndWaitReply(targetHex, cmd, timeoutSec = 0) {
    const pubkeyPrefix = this.normalizeTargetPrefix(targetHex);
    const token = this.nextCliToken();
    this.purgeTokenReplies(pubkeyPrefix, token);

    const sent = await this.sendMeshCmd(targetHex, `${token}${cmd}`, true);
    if (!sent || sent.type === "error") {
      const code = sent?.payload?.error_code;
      return { reply: null, error: `send error${code !== undefined ? ` (code=${code})` : ""}` };
    }

    const suggested = Number(sent.payload?.suggested_timeout || 8000);
    const defaultTimeoutMs = Math.max(8000, Math.round(((suggested / 800) * 1.5) * 1000));
    // Comme pour les requêtes binaires, la valeur fournie par l'appelant est
    // un minimum. Ne jamais raccourcir l'estimation calculée par le companion.
    const requestedTimeoutMs = timeoutSec > 0 ? Math.round(timeoutSec * 1000) : 0;
    const replyTimeoutMs = Math.max(requestedTimeoutMs, defaultTimeoutMs);
    const reply = await this.waitRepeaterReply(targetHex, token, replyTimeoutMs);
    if (reply === null) {
      return {
        reply: null,
        error: `timeout waiting reply to '${cmd}'`,
        routeFlood: Number(sent.payload?.type) === 1,
        suggestedTimeoutMs: suggested,
        waitMs: replyTimeoutMs,
      };
    }
    return {
      reply,
      error: null,
      routeFlood: Number(sent.payload?.type) === 1,
      suggestedTimeoutMs: suggested,
      waitMs: replyTimeoutMs,
    };
  }

  async sendRepeaterCmdNoReply(targetHex, cmd) {
    const token = this.nextCliToken();
    const sent = await this.sendMeshCmd(targetHex, `${token}${cmd}`, true);
    if (!sent || sent.type === "error") {
      const code = sent?.payload?.error_code;
      return `send error${code !== undefined ? ` (code=${code})` : ""}`;
    }
    return null;
  }
}

const ui = {
  connectBtn: document.querySelector("#connectBtn"),
  disconnectBtn: document.querySelector("#disconnectBtn"),
  startOtaBtn: document.querySelector("#startOtaBtn"),
  cancelOtaBtn: document.querySelector("#cancelOtaBtn"),
  refreshTargetsBtn: document.querySelector("#refreshTargetsBtn"),
  connectionMode: document.querySelector("#connectionMode"),
  baudrate: document.querySelector("#baudrate"),
  tcpTarget: document.querySelector("#tcpTarget"),
  tcpTargetField: document.querySelector("#tcpTargetField"),
  targetFilter: document.querySelector("#targetFilter"),
  clearTargetFilterBtn: document.querySelector("#clearTargetFilterBtn"),
  targetFilterStatus: document.querySelector("#targetFilterStatus"),
  targetSelect: document.querySelector("#targetSelect"),
  targetKey: document.querySelector("#targetKey"),
  targetPassword: document.querySelector("#targetPassword"),
  forceDirectPath: document.querySelector("#forceDirectPath"),
  suspendCompanionRxps: document.querySelector("#suspendCompanionRxps"),
  restorePathAfter: document.querySelector("#restorePathAfter"),
  rebootAfterAbort: document.querySelector("#rebootAfterAbort"),
  checkPathBtn: document.querySelector("#checkPathBtn"),
  pathLine: document.querySelector("#pathLine"),
  firmwareFile: document.querySelector("#firmwareFile"),
  chunkSize: document.querySelector("#chunkSize"),
  ackEvery: document.querySelector("#ackEvery"),
  noAckGap: document.querySelector("#noAckGap"),
  checkpointTimeout: document.querySelector("#checkpointTimeout"),
  autoTune: document.querySelector("#autoTune"),
  useTempRadio: document.querySelector("#useTempRadio"),
  tempRadioFreq: document.querySelector("#tempRadioFreq"),
  tempRadioBw: document.querySelector("#tempRadioBw"),
  tempRadioSf: document.querySelector("#tempRadioSf"),
  tempRadioCr: document.querySelector("#tempRadioCr"),
  tempRadioMins: document.querySelector("#tempRadioMins"),
  planLine: document.querySelector("#planLine"),
  connectionStatus: document.querySelector("#connectionStatus"),
  otaStatus: document.querySelector("#otaStatus"),
  metricsLine: document.querySelector("#metricsLine"),
  selfName: document.querySelector("#selfName"),
  selfKey: document.querySelector("#selfKey"),
  selfRadio: document.querySelector("#selfRadio"),
  nodePills: document.querySelector("#nodePills"),
  step1badge: document.querySelector("#step1badge"),
  step2badge: document.querySelector("#step2badge"),
  step3badge: document.querySelector("#step3badge"),
  rebootBtn: document.querySelector("#rebootBtn"),
  copyLogBtn: document.querySelector("#copyLogBtn"),
  saveLogBtn: document.querySelector("#saveLogBtn"),
  advancedToggle: document.querySelector("#advancedToggle"),
  advancedBody: document.querySelector("#advancedBody"),
  fileInfo: document.querySelector("#fileInfo"),
  clearLogBtn: document.querySelector("#clearLogBtn"),
  modalOverlay: document.querySelector("#modalOverlay"),
  modalMessage: document.querySelector("#modalMessage"),
  modalConfirmBtn: document.querySelector("#modalConfirmBtn"),
  modalCancelBtn: document.querySelector("#modalCancelBtn"),
  toastContainer: document.querySelector("#toastContainer"),
  progressBar: document.querySelector("#progressBar"),
  log: document.querySelector("#log"),
};

let client = null;
let otaRunning = false;
// Vrai pendant la préparation du firmware qui précède otaRunning : sans lui, un
// second clic pendant cet await lançait une seconde OTA sur la même cible.
let otaStarting = false;
let otaCancelRequested = false;
let otaCompleted = false;
// Compteurs de backpressure locale (code=3), partagés entre runBinaryOta et
// getOtaStatusBinary, remis à zéro à chaque transfert.
const otaBusyStats = { events: 0, sleepMs: 0 };
// État de la session cible pour le nettoyage d'une OTA interrompue, remis à
// zéro à chaque lancement. Le reboot de nettoyage exige un abort confirmé et
// aucun END émis : un END dont seule la réponse s'est perdue a pu valider une
// image, qu'un reboot appliquerait.
const otaTargetCleanup = { abortAttempted: false, abortConfirmed: false, endAttempted: false, sessionLeftOpen: false };
let lastSelfInfo = null;
// Verrou d'ecran maintenu pendant l'OTA. En USB OTG sur telephone, l'extinction
// de l'ecran endort l'onglet et gele l'alimentation des chunks en plein
// transfert. Le verrou est relache par le navigateur des que la page passe en
// arriere-plan : on le reprend au retour (visibilitychange).
let wakeLockSentinel = null;
let knownRepeaterTargets = [];
let lastDeviceInfo = null;
let lastPlanSummary = "";

// ── Preferences locales ────────────────────────────────────────────────────
// Tout etait a ressaisir a chaque ouverture : mode de connexion, hote TCP,
// preset OTA temporaire, reglages avances. On memorise ce qui n'est pas secret,
// par navigateur. Le mot de passe cible et le fichier firmware sont exclus
// deliberement.
const PREFS_KEY = "meshcore-web-ota.prefs.v1";
const PREFS_VERSION = 2;
const PREF_VALUE_FIELDS = [
  "connectionMode", "baudrate", "tcpTarget", "targetKey",
  "tempRadioFreq", "tempRadioBw", "tempRadioSf", "tempRadioCr", "tempRadioMins",
  "chunkSize", "ackEvery", "noAckGap", "checkpointTimeout",
];
const PREF_CHECK_FIELDS = ["forceDirectPath", "restorePathAfter", "autoTune", "useTempRadio", "suspendCompanionRxps"];

function setAdvancedOpen(open) {
  if (!ui.advancedBody || !ui.advancedToggle) return;
  ui.advancedBody.classList.toggle("open", open);
  ui.advancedToggle.classList.toggle("open", open);
  ui.advancedToggle.setAttribute("aria-expanded", String(open));
}

function savePrefs() {
  try {
    const data = {
      prefsVersion: PREFS_VERSION,
      advancedOpen: Boolean(ui.advancedBody?.classList.contains("open")),
    };
    for (const key of PREF_VALUE_FIELDS) {
      if (ui[key]) data[key] = String(ui[key].value ?? "");
    }
    for (const key of PREF_CHECK_FIELDS) {
      if (ui[key]) data[key] = Boolean(ui[key].checked);
    }
    localStorage.setItem(PREFS_KEY, JSON.stringify(data));
  } catch {
    // Navigation privee, quota plein, stockage bloque : sans consequence.
  }
}

function loadPrefs() {
  let data = null;
  try {
    data = JSON.parse(localStorage.getItem(PREFS_KEY) || "null");
  } catch {
    data = null;
  }
  if (!data || typeof data !== "object") return;
  // v1 -> v2 : le preset OTA par défaut passe de 869.4/SF5 à 869.525/SF6. Une
  // valeur restée égale à l'ancien défaut n'a pas été choisie : on la laisse au
  // nouveau. Une valeur réglée à la main est conservée.
  if ((Number(data.prefsVersion) || 1) < 2) {
    if (data.tempRadioFreq === "869.4") delete data.tempRadioFreq;
    if (data.tempRadioSf === "5") delete data.tempRadioSf;
  }
  for (const key of PREF_VALUE_FIELDS) {
    if (ui[key] && typeof data[key] === "string") ui[key].value = data[key];
  }
  for (const key of PREF_CHECK_FIELDS) {
    if (ui[key] && typeof data[key] === "boolean") ui[key].checked = data[key];
  }
  setAdvancedOpen(Boolean(data.advancedOpen));
}

// Restauration en attente du companion. Preset radio, airtime factor et RXPS
// sont enregistrés en flash par le companion : une OTA interrompue (BLE coupé,
// onglet fermé, plantage) le laissait sur le preset court, à 100 % de duty
// cycle, jusqu'à intervention manuelle. On note ce qu'il faudra remettre avant
// chaque changement, et on le remet au prochain branchement de CE companion.
// Enregistrement par companion (clé publique) : { preset, tuning, rxps, paths }.
//   preset / tuning : valeurs D'ORIGINE à remettre ; rxps : true = à réactiver ;
//   paths : { <clé 64 hex de la cible>: { prevLen, prevPath } }, chemin d'origine
//           du contact, forcé à 0 saut (et purgé par l'amorçage) pendant l'OTA.
// Deux règles : une valeur d'origine déjà notée n'est jamais écrasée (relancer
// une OTA après une restauration ratée, sans reconnexion, y aurait rangé le
// preset temporaire), et un champ n'est retiré qu'une fois sa restauration
// CONFIRMÉE par le companion.
// L'ancien format (v1) n'avait qu'un emplacement, écrasé dès qu'on branchait un
// autre companion : il reste lu, puis migré à la première écriture.
const PENDING_RESTORE_KEY = "meshcore-web-ota.pending-restore.v1";
const PENDING_RESTORE_MAP_KEY = "meshcore-web-ota.pending-restore.v2";

function currentCompanionKey() {
  return String(lastSelfInfo?.public_key || "");
}

function readStoredObject(key) {
  try {
    const value = JSON.parse(localStorage.getItem(key) || "null");
    return value && typeof value === "object" ? value : null;
  } catch {
    return null;
  }
}

function pendingRestoreIsEmpty(rec) {
  if (!rec || typeof rec !== "object") return true;
  const hasPaths = rec.paths && typeof rec.paths === "object" && Object.keys(rec.paths).length > 0;
  return !rec.preset && !rec.tuning && !rec.rxps && !hasPaths;
}

function loadPendingRestore(companionKey = currentCompanionKey()) {
  if (!companionKey) return null;
  const map = readStoredObject(PENDING_RESTORE_MAP_KEY);
  const rec = map ? map[companionKey] : null;
  if (rec && typeof rec === "object") return rec;
  const legacy = readStoredObject(PENDING_RESTORE_KEY);
  return legacy && legacy.companionKey === companionKey ? legacy : null;
}

function savePendingRestore(rec, companionKey = currentCompanionKey()) {
  if (!companionKey) return;
  try {
    const map = readStoredObject(PENDING_RESTORE_MAP_KEY) || {};
    if (pendingRestoreIsEmpty(rec)) delete map[companionKey];
    else map[companionKey] = { ...rec, companionKey };
    if (Object.keys(map).length > 0) localStorage.setItem(PENDING_RESTORE_MAP_KEY, JSON.stringify(map));
    else localStorage.removeItem(PENDING_RESTORE_MAP_KEY);
    // L'emplacement v1 de ce companion vient d'être repris dans la table.
    const legacy = readStoredObject(PENDING_RESTORE_KEY);
    if (legacy && legacy.companionKey === companionKey) localStorage.removeItem(PENDING_RESTORE_KEY);
  } catch {
    // Stockage indisponible : on perd seulement la reprise après interruption.
  }
}

function notePendingRestore(patch, companionKey = currentCompanionKey()) {
  if (!companionKey || !patch) return;
  const base = loadPendingRestore(companionKey) || {};
  const next = { ...base };
  for (const field of ["preset", "tuning", "rxps"]) {
    if (patch[field] && !base[field]) next[field] = patch[field];
  }
  if (patch.paths) {
    next.paths = { ...(base.paths || {}) };
    for (const [targetKey, value] of Object.entries(patch.paths)) {
      if (!next.paths[targetKey]) next.paths[targetKey] = value;
    }
  }
  next.savedAt = Date.now();
  savePendingRestore(next, companionKey);
}

// Retire de l'enregistrement ce qui est confirmé ({ preset, tuning, rxps:
// booléens, paths: [clés cibles] }). Vrai s'il ne reste rien à restaurer.
function settlePendingRestore(confirmed, companionKey = currentCompanionKey()) {
  const rec = loadPendingRestore(companionKey);
  if (pendingRestoreIsEmpty(rec)) {
    if (rec) savePendingRestore(null, companionKey);
    return true;
  }
  const next = { ...rec };
  for (const field of ["preset", "tuning", "rxps"]) {
    if (confirmed?.[field]) delete next[field];
  }
  if (next.paths && Array.isArray(confirmed?.paths)) {
    next.paths = { ...next.paths };
    for (const targetKey of confirmed.paths) delete next.paths[targetKey];
  }
  savePendingRestore(next, companionKey);
  return pendingRestoreIsEmpty(next);
}

// Remet sur le companion ce que `rec` liste (airtime factor, preset radio, puis
// RXPS : le firmware recalcule ses périodes RXPS pour le SF/BW en vigueur au
// moment où on le réactive). Chaque champ n'est « confirmé » que sur un OK du
// companion ; un timeout ou une exception le laisse à restaurer.
async function restoreCompanionSettings(rec) {
  const confirmed = {};
  const failed = [];
  if (rec?.tuning) {
    try {
      const r = await client.setTuningParams(rec.tuning.rx_delay_base, rec.tuning.airtime_factor);
      if (!r.ok) throw new Error(r.error || "set tuning error");
      confirmed.tuning = true;
      appendLog(`Airtime factor companion restauré (${rec.tuning.airtime_factor}).`);
    } catch (e) {
      failed.push("tuning");
      appendLog(`Warning: restauration airtime factor échouée (${e.message}) — vérifie les réglages du companion.`);
    }
  }
  if (rec?.preset) {
    try {
      await restoreLocalRadioPresetAfterOta(rec.preset);
      confirmed.preset = true;
    } catch (e) {
      failed.push("preset");
      appendLog(`Warning: restauration preset client échouée: ${e.message}`);
    }
  }
  if (rec?.rxps) {
    try {
      const r = await client.setCustomVar("rxps", "1");
      if (!r.ok) throw new Error(r.error || "set rxps error");
      confirmed.rxps = true;
      appendLog("RXPS companion réactivé.");
    } catch (e) {
      failed.push("rxps");
      appendLog(`Warning: réactivation du RXPS companion échouée (${e.message}) — réactive-le dans l'appli (variable rxps = 1).`);
    }
  }
  return { confirmed, failed };
}

// Chemins de contact laissés forcés (0 saut) ou purgés par une OTA interrompue.
// On ne remet l'ancien que si le contact est encore dans l'état où l'OTA l'a
// laissé : un chemin réappris depuis est plus à jour que celui qu'on a noté.
// Renvoie les clés cibles réglées (restaurées ou devenues sans objet).
async function restorePendingContactPaths(rec) {
  const settled = [];
  for (const [targetKey, noted] of Object.entries(rec?.paths || {})) {
    const prevLen = Number(noted?.prevLen);
    const prevPathHex = normalizeHex(noted?.prevPath || "");
    if (!isValidPathLen(prevLen)) {
      settled.push(targetKey);
      continue;
    }
    if (!client?.connected) break;
    try {
      const contact = await fetchContactRecord(targetKey, true);
      if (!contact) {
        appendLog(`Chemin d'origine vers ${targetKeyPreview(targetKey)} : contact absent du companion, rien à restaurer.`);
        settled.push(targetKey);
        continue;
      }
      const curLen = Number(contact.out_path_len);
      if (curLen === prevLen && normalizeHex(contact.out_path || "") === prevPathHex) {
        settled.push(targetKey);
        continue;
      }
      if (curLen !== OUT_PATH_UNKNOWN && !contactIsDirectPath(contact)) {
        appendLog(
          `Chemin vers ${targetKeyPreview(targetKey)} réappris depuis l'OTA interrompue `
          + `(${describeContactPath(contact)}) : conservé.`
        );
        settled.push(targetKey);
        continue;
      }
      const res = await client.setContactOutPath(contact, prevLen, hexToBytes(prevPathHex));
      if (res.ok) {
        appendLog(`Chemin d'origine restauré vers ${targetKeyPreview(targetKey)} après une OTA interrompue.`);
        settled.push(targetKey);
      } else {
        appendLog(`Warning: restauration du chemin d'origine vers ${targetKeyPreview(targetKey)} échouée (${res.error}).`);
      }
    } catch (e) {
      appendLog(`Warning: restauration du chemin d'origine vers ${targetKeyPreview(targetKey)} échouée (${e.message}).`);
    }
  }
  return settled;
}

async function recoverPendingCompanionRestore(selfInfo) {
  const companionKey = String(selfInfo?.public_key || "");
  const rec = companionKey ? loadPendingRestore(companionKey) : null;
  if (pendingRestoreIsEmpty(rec)) return true;
  appendLog("Une OTA précédente s'est interrompue avant de restaurer ce companion : restauration…");
  const { confirmed } = await restoreCompanionSettings(rec);
  confirmed.paths = await restorePendingContactPaths(rec);
  const allDone = settlePendingRestore(confirmed, companionKey);
  if (allDone) {
    showToast("Réglages du companion restaurés après une OTA interrompue", "ok");
  } else {
    appendLog("Restauration incomplète : elle sera retentée à la prochaine connexion de ce companion (ou au prochain lancement d'OTA).");
  }
  return allDone;
}

function attachPrefsPersistence() {
  for (const key of [...PREF_VALUE_FIELDS, ...PREF_CHECK_FIELDS]) {
    const el = ui[key];
    if (!el) continue;
    el.addEventListener("change", savePrefs);
    el.addEventListener("input", savePrefs);
  }
}

const LOG_MAX_CHARS = 200000;
// Marge sous laquelle on considere que l'utilisateur "suit" la fin du journal.
const LOG_STICK_PX = 24;

function appendLog(line) {
  // Mesure AVANT d'ecrire : autrement la nouvelle ligne a deja decale le
  // scrollHeight et tout defilement parait "en bas".
  const wasAtBottom =
    ui.log.scrollHeight - ui.log.scrollTop - ui.log.clientHeight < LOG_STICK_PX;

  let value = `${ui.log.value}[${nowTime()}] ${line}\n`;
  if (value.length > LOG_MAX_CHARS) {
    const cut = value.indexOf("\n", value.length - Math.floor(LOG_MAX_CHARS * 0.75));
    // indexOf peut ne rien trouver (une seule ligne enorme) : on repart de zero
    // plutot que de garder l'integralite avec un entete mensonger.
    value = `[journal tronqué]\n${cut >= 0 ? value.slice(cut + 1) : ""}`;
  }
  ui.log.value = value;
  // Relire pendant un transfert de 20 min etait impossible : le journal
  // ramenait en bas a chaque ligne. On ne suit que si l'utilisateur y est reste.
  if (wasAtBottom) ui.log.scrollTop = ui.log.scrollHeight;
}

function showToast(message, kind = "") {
  if (!ui.toastContainer) return;
  const toast = document.createElement("div");
  toast.className = `toast${kind ? ` ${kind}` : ""}`;
  toast.textContent = message;
  ui.toastContainer.appendChild(toast);
  setTimeout(() => toast.remove(), 3500);
}

function showConfirm(message) {
  if (!ui.modalOverlay || !ui.modalMessage) {
    return Promise.resolve(window.confirm(message));
  }
  return new Promise((resolve) => {
    const previousFocus = document.activeElement;
    ui.modalMessage.textContent = message;
    ui.modalOverlay.hidden = false;
    ui.modalConfirmBtn.focus();

    // La modale confirme un reboot distant : Echap doit annuler, et le focus ne
    // doit pas s'echapper vers les boutons de la page derriere l'overlay.
    const onKeyDown = (e) => {
      if (e.key === "Escape") {
        e.preventDefault();
        done(false);
        return;
      }
      if (e.key !== "Tab") return;
      e.preventDefault();
      const target = document.activeElement === ui.modalConfirmBtn
        ? ui.modalCancelBtn
        : ui.modalConfirmBtn;
      target.focus();
    };

    const done = (value) => {
      document.removeEventListener("keydown", onKeyDown, true);
      ui.modalOverlay.hidden = true;
      ui.modalConfirmBtn.onclick = null;
      ui.modalCancelBtn.onclick = null;
      ui.modalOverlay.onclick = null;
      previousFocus?.focus?.();
      resolve(value);
    };

    document.addEventListener("keydown", onKeyDown, true);
    ui.modalConfirmBtn.onclick = () => done(true);
    ui.modalCancelBtn.onclick = () => done(false);
    ui.modalOverlay.onclick = (e) => {
      if (e.target === ui.modalOverlay) done(false);
    };
  });
}

function updateStepBadges() {
  const connected = Boolean(client && client.connected);
  const hasTarget = getSelectedTargetHex().length >= 12;
  const hasFile = Boolean(ui.firmwareFile?.files && ui.firmwareFile.files[0]);
  if (ui.step1badge) ui.step1badge.classList.toggle("done", connected);
  if (ui.step2badge) ui.step2badge.classList.toggle("done", connected && hasTarget && hasFile);
  if (ui.step3badge) ui.step3badge.classList.toggle("done", otaCompleted);
}

function setConnectionStatus(text, state = "") {
  ui.connectionStatus.textContent = text;
  ui.connectionStatus.className = state;
  if (ui.nodePills) ui.nodePills.style.display = state === "ok" ? "flex" : "none";
  updateStepBadges();
}

function setOtaStatus(text) {
  ui.otaStatus.textContent = text;
}

function setProgress(percent) {
  const p = Math.max(0, Math.min(100, Number(percent) || 0));
  ui.progressBar.classList.remove("indeterminate");
  ui.progressBar.style.width = `${p}%`;
}

function setProgressIndeterminate() {
  ui.progressBar.classList.add("indeterminate");
}

function getTransportLabel(transport) {
  if (transport === "web_usb") return "WebUSB";
  if (transport === "web_ble") return "Web Bluetooth";
  if (transport === "web_tcp") return "TCP (pont)";
  return "Web Serial";
}

function updateConnectionModeUi() {
  const mode = String(ui.connectionMode?.value || "usb");
  const isBle = mode === "ble";
  const isTcp = mode === "tcp";
  if (ui.baudrate) ui.baudrate.disabled = isBle || isTcp;
  if (ui.tcpTargetField) ui.tcpTargetField.style.display = isTcp ? "" : "none";
  if (ui.connectBtn) {
    ui.connectBtn.textContent = isBle ? "Connecter BLE" : (isTcp ? "Connecter TCP" : "Connecter USB");
  }
}

function formatRadioPresetText(presetLike) {
  const preset = normalizeRadioPreset(presetLike);
  if (!preset) return "-";
  return `${formatRadioValue(preset.freq)} MHz | BW ${formatRadioValue(preset.bw, 1)} kHz | SF${preset.sf} | CR${preset.cr}`;
}

function targetKeyPreview(fullKey) {
  const clean = normalizeHex(fullKey);
  if (clean.length < 12) return clean || "-";
  return `${clean.slice(0, 12)}...`;
}

function getSelectedTargetHex() {
  const selected = normalizeHex(ui.targetSelect?.value || "");
  if (selected.length >= 12) return selected;
  const manual = normalizeHex(ui.targetKey?.value || "");
  if (manual.length >= 12) return manual;
  return "";
}

function isRepeaterContact(contact) {
  return Number(contact?.type) === CONTACT_TYPE.REPEATER;
}

function buildRepeaterOptionLabel(contact) {
  const name = String(contact?.adv_name || "").trim() || "Repeater";
  const key = normalizeHex(contact?.public_key || "");
  const suffix = key.length >= 12 ? key.slice(0, 12) : key;
  return `${name} (${suffix})`;
}

function normalizeTargetFilterText(value) {
  return String(value || "")
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .trim();
}

function getTargetFilterTerms() {
  return normalizeTargetFilterText(ui.targetFilter?.value || "")
    .split(/\s+/)
    .filter(Boolean);
}

function getFilteredRepeaterTargets() {
  const terms = getTargetFilterTerms();
  if (terms.length === 0) return [...knownRepeaterTargets];
  return knownRepeaterTargets.filter((target) => (
    terms.every((term) => target.searchText.includes(term))
  ));
}

function findKnownRepeaterTarget(value) {
  const clean = normalizeHex(value || "");
  if (clean.length < 12) return null;
  return knownRepeaterTargets.find((target) => (
    target.key === clean || target.key.startsWith(clean) || clean.startsWith(target.key)
  )) || null;
}

function renderTargetRepeaterSelect(preferredValue = "") {
  if (!ui.targetSelect) return;

  const current = normalizeHex(
    preferredValue || ui.targetSelect.value || ui.targetKey?.value || ""
  );
  const selectedTarget = findKnownRepeaterTarget(current);
  const matches = getFilteredRepeaterTargets();
  const visibleTargets = [...matches];
  const selectionPinned = Boolean(
    selectedTarget && !visibleTargets.some((target) => target.key === selectedTarget.key)
  );
  if (selectionPinned) visibleTargets.unshift(selectedTarget);

  ui.targetSelect.innerHTML = "";
  const placeholder = document.createElement("option");
  placeholder.value = "";
  if (knownRepeaterTargets.length === 0) {
    placeholder.textContent = "Aucun répéteur disponible";
  } else if (getTargetFilterTerms().length > 0 && matches.length === 0) {
    placeholder.textContent = "Aucun répéteur ne correspond";
  } else {
    placeholder.textContent = "Sélectionner un répéteur…";
  }
  ui.targetSelect.appendChild(placeholder);

  for (const target of visibleTargets) {
    const option = document.createElement("option");
    option.value = target.key;
    option.textContent = target.label;
    ui.targetSelect.appendChild(option);
  }
  ui.targetSelect.value = selectedTarget?.key || "";

  const queryActive = getTargetFilterTerms().length > 0;
  if (ui.targetFilterStatus) {
    if (knownRepeaterTargets.length === 0) {
      ui.targetFilterStatus.textContent = "Aucun répéteur chargé";
    } else if (!queryActive) {
      ui.targetFilterStatus.textContent = `${knownRepeaterTargets.length} répéteur${knownRepeaterTargets.length > 1 ? "s" : ""}`;
    } else {
      ui.targetFilterStatus.textContent =
        `${matches.length} résultat${matches.length > 1 ? "s" : ""} sur ${knownRepeaterTargets.length}`
        + (selectionPinned ? " · sélection actuelle conservée" : "");
    }
  }
  if (ui.clearTargetFilterBtn) {
    ui.clearTargetFilterBtn.disabled = !client?.connected || otaRunning || !String(ui.targetFilter?.value || "");
  }
}

function resetTargetRepeaterSelect(clearFilter = true) {
  knownRepeaterTargets = [];
  if (clearFilter && ui.targetFilter) ui.targetFilter.value = "";
  renderTargetRepeaterSelect("");
}

function updateTargetRepeaterSelect(contacts, keepCurrent = true) {
  if (!ui.targetSelect) return;
  const manual = normalizeHex(ui.targetKey?.value || "");
  const previous = keepCurrent
    ? normalizeHex(ui.targetSelect.value || manual)
    : "";

  const repeaters = Object.values(contacts || {})
    .filter((c) => isRepeaterContact(c) && normalizeHex(c.public_key || "").length >= 12)
    .sort((a, b) => {
      const la = Number(a.last_advert || 0);
      const lb = Number(b.last_advert || 0);
      if (lb !== la) return lb - la;
      const na = String(a.adv_name || "").toLowerCase();
      const nb = String(b.adv_name || "").toLowerCase();
      return na.localeCompare(nb);
    });

  knownRepeaterTargets = repeaters.map((contact) => {
    const key = normalizeHex(contact.public_key || "");
    const label = buildRepeaterOptionLabel(contact);
    return {
      key,
      label,
      searchText: normalizeTargetFilterText(`${contact.adv_name || ""} ${label} ${key}`),
    };
  });

  renderTargetRepeaterSelect(previous);
  const selected = normalizeHex(ui.targetSelect.value || "");
  if (!manual && selected && ui.targetKey) {
    ui.targetKey.value = selected;
  }
}

function updateLiveMetrics(transport, doneBytes, totalBytes, startTs, attempts, sendFailures, serverRejects = 0) {
  const pct = totalBytes > 0 ? Math.floor((doneBytes * 100) / totalBytes) : 0;
  const elapsedSec = Math.max(0.001, (performance.now() - startTs) / 1000.0);
  const rateBps = doneBytes / elapsedSec;
  const remainingBytes = Math.max(0, totalBytes - doneBytes);
  const etaSec = rateBps > 0 ? (remainingBytes / rateBps) : NaN;
  const sendFailureRatePct = attempts > 0 ? (sendFailures * 100.0 / attempts) : 0.0;
  const serverRejectRatePct = attempts > 0 ? (serverRejects * 100.0 / attempts) : 0.0;
  const totalRejects = sendFailures + serverRejects;
  const totalRejectRatePct = attempts > 0 ? (totalRejects * 100.0 / attempts) : 0.0;
  const tr = transport === "binary_req" ? "binary" : "text";

  if (!Number.isFinite(etaSec) || doneBytes <= 0) {
    ui.metricsLine.textContent =
      `Transport ${tr} | ${pct}% | Estimation en cours… | Rejets ${totalRejects}/${attempts} (${totalRejectRatePct.toFixed(2)}%)`;
    return;
  }

  ui.metricsLine.textContent =
    `Transport ${tr} | ${pct}% | ${(rateBps / 1024).toFixed(2)} ko/s | Restant ~${formatDuration(etaSec)} | `
    + `Rejets ${totalRejects}/${attempts} (${totalRejectRatePct.toFixed(2)}%) `
    + `[send ${sendFailures}/${attempts} ${sendFailureRatePct.toFixed(2)}%, `
    + `srv ${serverRejects}/${attempts} ${serverRejectRatePct.toFixed(2)}%]`;
}

// L'etape 2 est-elle utilisable ? (cible resolue + firmware lisible)
function otaInputsReady() {
  const hasTarget = getSelectedTargetHex().length >= 12;
  const hasFile = Boolean(ui.firmwareFile?.files && ui.firmwareFile.files[0]);
  return hasTarget && hasFile;
}

function updateButtons() {
  const connected = Boolean(client && client.connected);
  const mode = String(ui.connectionMode?.value || "usb");
  const isBle = mode === "ble";
  const isTcp = mode === "tcp";
  ui.connectBtn.disabled = connected || otaRunning;
  ui.disconnectBtn.disabled = !connected || otaRunning;
  // Le bouton etait vert des la connexion : le clic ne faisait que logger
  // "aucun firmware selectionne". On le grise tant que l'etape 2 est incomplete.
  ui.startOtaBtn.disabled = !connected || otaRunning || otaStarting || !otaInputsReady();
  ui.cancelOtaBtn.disabled = !otaRunning;
  if (ui.refreshTargetsBtn) ui.refreshTargetsBtn.disabled = !connected || otaRunning;
  if (ui.targetSelect) ui.targetSelect.disabled = !connected || otaRunning;
  if (ui.targetFilter) ui.targetFilter.disabled = !connected || otaRunning;
  if (ui.clearTargetFilterBtn) {
    ui.clearTargetFilterBtn.disabled = !connected || otaRunning || !String(ui.targetFilter?.value || "");
  }
  if (ui.targetKey) ui.targetKey.disabled = otaRunning;
  if (ui.targetPassword) ui.targetPassword.disabled = otaRunning;
  if (ui.firmwareFile) ui.firmwareFile.disabled = otaRunning;
  if (ui.connectionMode) ui.connectionMode.disabled = otaRunning;
  if (ui.baudrate) ui.baudrate.disabled = otaRunning || isBle || isTcp;
  if (ui.tcpTarget) ui.tcpTarget.disabled = otaRunning || connected;
  if (ui.rebootBtn) ui.rebootBtn.disabled = otaRunning || !connected;
  if (ui.forceDirectPath) ui.forceDirectPath.disabled = otaRunning;
  if (ui.restorePathAfter) ui.restorePathAfter.disabled = otaRunning || !ui.forceDirectPath?.checked;
  if (ui.checkPathBtn) ui.checkPathBtn.disabled = otaRunning || !connected;
  if (ui.useTempRadio) {
    ui.useTempRadio.disabled = otaRunning;
  }
  updateTempRadioInputsState();
  updateStepBadges();
}

function updateTuneInputsState() {
  const auto = Boolean(ui.autoTune?.checked);
  if (ui.chunkSize) ui.chunkSize.disabled = auto;
  if (ui.ackEvery) ui.ackEvery.disabled = auto;
  if (ui.noAckGap) ui.noAckGap.disabled = auto;
  if (ui.checkpointTimeout) ui.checkpointTimeout.disabled = auto;
}

function updateTempRadioInputsState() {
  const useTemp = Boolean(ui.useTempRadio?.checked) && !otaRunning;
  if (ui.tempRadioFreq) ui.tempRadioFreq.disabled = !useTemp;
  if (ui.tempRadioBw) ui.tempRadioBw.disabled = !useTemp;
  if (ui.tempRadioSf) ui.tempRadioSf.disabled = !useTemp;
  if (ui.tempRadioCr) ui.tempRadioCr.disabled = !useTemp;
  if (ui.tempRadioMins) ui.tempRadioMins.disabled = !useTemp;
}

function updatePlanLine(logToConsole = true) {
  const file = ui.firmwareFile?.files && ui.firmwareFile.files[0];
  // La taille du fichier n'est pas celle du transfert : un .uf2 porte 256
  // octets de payload par bloc de 512, un .hex est du texte, et le gzip divise
  // le tout par ~2. On prend le payload prepare des qu'il est disponible.
  const preparedSize = preparedPayloadSize();
  const fwSize = preparedSize > 0 ? preparedSize : (file ? Number(file.size || 0) : 0);
  const chunkInput = Number.parseInt(ui.chunkSize?.value || "0", 10) || 0;
  const ackEvery = Number.parseInt(ui.ackEvery?.value || "0", 10) || 0;
  let planText = "Plan OTA: sélectionne un firmware";

  if (!file || fwSize <= 0 || chunkInput < 1) {
    if (ui.planLine) ui.planLine.textContent = planText;
    return planText;
  }

  const binaryChunk = clamp(chunkInput, 16, OTA_BINARY_MAX_CHUNK);
  const binaryChunks = Math.ceil(fwSize / binaryChunk);

  const safeTextLimit = maxOtaChunkForOffset(Math.max(0, fwSize - 1));
  if (safeTextLimit < 16) {
    planText = `Plan OTA: binaire ~${binaryChunks} chunks (chunk ${binaryChunk}), fallback texte indisponible`;
    if (ui.planLine) ui.planLine.textContent = planText;
    if (logToConsole && planText !== lastPlanSummary) {
      appendLog(planText);
      lastPlanSummary = planText;
    }
    return planText;
  }
  const textChunk = Math.min(binaryChunk, 80, safeTextLimit);
  const textChunks = estimateOtaChunkCount(fwSize, textChunk);
  planText =
    `Plan OTA: binaire ~${binaryChunks} chunks (chunk ${binaryChunk}, ack ${ackEvery || 1}) | `
    + `fallback texte ~${textChunks} chunks (chunk ${textChunk})`;
  if (ui.planLine) ui.planLine.textContent = planText;
  if (logToConsole && planText !== lastPlanSummary) {
    appendLog(planText);
    lastPlanSummary = planText;
  }
  return planText;
}

function applyAutoOtaSettings(logReason = null) {
  if (!ui.autoTune?.checked) return null;
  const tuning = computeAutoOtaSettings(lastSelfInfo);

  ui.chunkSize.value = String(tuning.chunkSize);
  ui.ackEvery.value = String(tuning.ackEvery);
  ui.noAckGap.value = String(tuning.noAckGapMs);
  ui.checkpointTimeout.value = String(tuning.checkpointTimeoutMs);
  updatePlanLine();

  if (logReason) {
    if (tuning.profile) {
      appendLog(
        `Auto tuning (${logReason}): chunk=${tuning.chunkSize} ack=${tuning.ackEvery} `
        + `gap=${tuning.noAckGapMs}ms timeout=${tuning.checkpointTimeoutMs}ms `
        + `| BW=${tuning.profile.bwKhz.toFixed(1)} SF=${tuning.profile.sf} CR=${tuning.profile.cr}`
      );
    } else {
      appendLog(
        `Auto tuning (${logReason}): chunk=${tuning.chunkSize} ack=${tuning.ackEvery} `
        + `gap=${tuning.noAckGapMs}ms timeout=${tuning.checkpointTimeoutMs}ms (fallback)`
      );
    }
  }
  return tuning;
}

function applyAutoOtaSettingsForPreset(preset, logReason = null) {
  const norm = normalizeRadioPreset(preset);
  if (!norm) {
    throw new Error("Preset radio invalide pour auto tuning");
  }
  const profile = estimateOtaRadioProfile(norm.bw, norm.sf, norm.cr);
  const tuning = computeAutoOtaSettingsFromProfile(profile);

  ui.chunkSize.value = String(tuning.chunkSize);
  ui.ackEvery.value = String(tuning.ackEvery);
  ui.noAckGap.value = String(tuning.noAckGapMs);
  ui.checkpointTimeout.value = String(tuning.checkpointTimeoutMs);
  updatePlanLine(true);

  if (logReason) {
    appendLog(
      `Auto tuning (${logReason}): chunk=${tuning.chunkSize} ack=${tuning.ackEvery} `
      + `gap=${tuning.noAckGapMs}ms timeout=${tuning.checkpointTimeoutMs}ms `
      + `| BW=${norm.bw.toFixed(1)} SF=${norm.sf} CR=${norm.cr}`
    );
  }
  return tuning;
}

function recalcAutoFromCurrentSelection(logReason = null) {
  if (!ui.autoTune?.checked) return null;
  if (ui.useTempRadio?.checked) {
    try {
      const preset = readTempRadioPresetFromUi();
      return applyAutoOtaSettingsForPreset(preset, logReason);
    } catch (e) {
      if (logReason) {
        appendLog(`Auto tuning ignoré (preset OTA invalide): ${e.message}`);
      }
      return null;
    }
  }
  return applyAutoOtaSettings(logReason);
}

// Prépare les DEUX formes du firmware (brute et gzip) sans en choisir une :
// le choix dépend de la capacité de la cible ('gz=' dans la réponse START,
// connue seulement après la sonde) — voir chooseFirmwareVariant(). Le gzip
// réduit le volume transmis de ~40-50% quand la cible sait décompresser
// (bootloader arduino-pico, inflater ROM des ESP32).
async function getFirmwareBytes(file, quiet = false) {
  // Silencieux a la selection du fichier (on prepare juste pour afficher la
  // taille reelle et le plan) ; bavard au lancement de l'OTA.
  const say = quiet ? () => {} : appendLog;
  const sourceBytes = new Uint8Array(await file.arrayBuffer());
  const fileName = lowerFileName(file);
  say(`Lecture firmware: ${file.name} (${formatByteCount(sourceBytes.length)})`);

  const canGzip = typeof CompressionStream === "function";
  const canGunzip = typeof DecompressionStream === "function";

  const buildGzCandidate = async (rawBytes) => {
    if (!canGzip) {
      say("Firmware: CompressionStream indisponible, forme gzip non préparée");
      return null;
    }
    const gzipPayload = await gzipBytes(rawBytes);
    if (gzipPayload.length >= rawBytes.length) {
      say("Firmware: gzip sans gain, forme gzip écartée");
      return null;
    }
    say(
      `Firmware: forme gzip prête ${formatByteCount(rawBytes.length)} -> ${formatByteCount(gzipPayload.length)} `
      + `(${Math.round((1 - (gzipPayload.length / rawBytes.length)) * 100)}% de moins si la cible décompresse)`
    );
    return gzipPayload;
  };

  if (fileName.endsWith(".zip")) {
    say("Firmware: format source détecté = paquet DFU nRF52 (zip)");
    const binBytes = await extractDfuZipImage(sourceBytes);
    return {
      sourceFormat: "dfu-zip",
      originalSize: sourceBytes.length,
      extractedSize: binBytes.length,
      rawBytes: binBytes,
      gzBytes: await buildGzCandidate(binBytes),
    };
  }

  if (fileName.endsWith(".hex")) {
    say("Firmware: format source détecté = intel hex (nRF52)");
    const binBytes = convertIntelHexToBin(sourceBytes);
    return {
      sourceFormat: "hex",
      originalSize: sourceBytes.length,
      extractedSize: binBytes.length,
      rawBytes: binBytes,
      gzBytes: await buildGzCandidate(binBytes),
    };
  }

  if (fileName.endsWith(".uf2")) {
    say("Firmware: format source détecté = uf2");
    const binBytes = convertUf2ToBin(sourceBytes);
    return {
      sourceFormat: "uf2",
      originalSize: sourceBytes.length,
      extractedSize: binBytes.length,
      rawBytes: binBytes,
      gzBytes: await buildGzCandidate(binBytes),
    };
  }

  const isGzip = fileName.endsWith(".gz");
  say(`Firmware: format source détecté = ${isGzip ? "bin.gz" : "bin"}`);

  if (isGzip) {
    let rawBytes = null;
    if (canGunzip) {
      try {
        rawBytes = await gunzipBytes(sourceBytes);
      } catch (e) {
        say(`Firmware: décompression du .gz impossible (${e.message}), forme brute non préparée`);
      }
    } else {
      say("Firmware: DecompressionStream indisponible, forme brute non préparée");
    }
    return {
      sourceFormat: "bin.gz",
      originalSize: sourceBytes.length,
      extractedSize: rawBytes ? rawBytes.length : null,
      rawBytes,
      gzBytes: sourceBytes,
    };
  }

  return {
    sourceFormat: "bin",
    originalSize: sourceBytes.length,
    extractedSize: sourceBytes.length,
    rawBytes: sourceBytes,
    gzBytes: await buildGzCandidate(sourceBytes),
  };
}

// Preparation memorisee du firmware selectionne. Elle sert deux fois : a la
// selection du fichier, pour afficher la taille REELLEMENT transmise (un .uf2
// ou un .hex ne pese pas ce que pese le .bin qu'il contient) et un plan OTA
// juste, puis au lancement, sans refaire conversion et compression.
let preparedFirmware = null; // { key, info, variants }
let firmwarePrepareToken = 0;

function firmwareFileKey(file) {
  return file ? `${file.name}|${file.size}|${file.lastModified}` : "";
}

async function prepareFirmware(file, { quiet = false, withMd5 = false } = {}) {
  if (!file) {
    preparedFirmware = null;
    return null;
  }
  const key = firmwareFileKey(file);
  if (preparedFirmware?.key !== key) {
    const info = await getFirmwareBytes(file, quiet);
    preparedFirmware = { key, info, variants: null };
  }
  if (withMd5 && !preparedFirmware.variants) {
    const info = preparedFirmware.info;
    preparedFirmware.variants = {
      raw: info.rawBytes
        ? { bytes: info.rawBytes, md5: md5Hex(info.rawBytes), format: "bin" }
        : null,
      gz: info.gzBytes
        ? { bytes: info.gzBytes, md5: md5Hex(info.gzBytes), format: "bin.gz" }
        : null,
    };
  }
  return preparedFirmware;
}

// Taille du payload qui partira reellement sur l'air : la forme gzip si elle
// existe (les cibles sans gzip recoivent la brute, le plan reste indicatif).
function preparedPayloadSize() {
  const info = preparedFirmware?.info;
  if (!info) return 0;
  if (info.gzBytes) return info.gzBytes.length;
  if (info.rawBytes) return info.rawBytes.length;
  return 0;
}

function describePreparedFirmware(file) {
  const info = preparedFirmware?.info;
  if (!info) return `${file.name} — ${formatByteCount(file.size)}`;
  const parts = [`${file.name} — ${formatByteCount(info.originalSize)}`];
  if (info.sourceFormat !== "bin" && Number.isFinite(info.extractedSize)) {
    parts.push(`${info.sourceFormat} → bin ${formatByteCount(info.extractedSize)}`);
  }
  if (info.gzBytes && info.rawBytes && info.gzBytes.length < info.rawBytes.length) {
    const gain = Math.round((1 - (info.gzBytes.length / info.rawBytes.length)) * 100);
    parts.push(`gzip ${formatByteCount(info.gzBytes.length)} (−${gain}%)`);
  } else if (info.sourceFormat === "bin.gz") {
    parts.push("déjà gzip");
  }
  return parts.join("  ·  ");
}

function setFileInfoText(text, visible = true) {
  if (!ui.fileInfo) return;
  ui.fileInfo.textContent = text;
  ui.fileInfo.classList.toggle("visible", visible);
}

// Prepare en tache de fond a la selection du fichier. Le jeton evite qu'une
// preparation lente (gros .hex) ecrase l'affichage d'un fichier choisi depuis.
async function onFirmwareFileSelected() {
  const file = ui.firmwareFile?.files && ui.firmwareFile.files[0];
  firmwarePrepareToken += 1;
  const token = firmwarePrepareToken;

  if (!file) {
    preparedFirmware = null;
    setFileInfoText("—", false);
    updatePlanLine(true);
    updateButtons();
    return;
  }

  setFileInfoText(`${file.name} — ${formatByteCount(file.size)}  ·  analyse…`);
  updateButtons();
  try {
    await prepareFirmware(file, { quiet: true });
    if (token !== firmwarePrepareToken) return;
    setFileInfoText(describePreparedFirmware(file));
  } catch (e) {
    if (token !== firmwarePrepareToken) return;
    preparedFirmware = null;
    setFileInfoText(`${file.name} — illisible : ${e.message}`);
    appendLog(`Firmware illisible: ${e.message}`);
  }
  updatePlanLine(true);
  updateButtons();
}

async function getOtaStatus(targetHex, timeoutSec = 10) {
  const maxAttempts = 2;
  let lastErr = null;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    const res = await client.sendRepeaterCmdAndWaitReply(targetHex, "ota status", timeoutSec);
    if (!res.error) {
      return { reply: res.reply, status: parseOtaStatus(res.reply), error: null };
    }
    lastErr = res.error;
    if (attempt + 1 < maxAttempts) await sleep(200 * (attempt + 1));
  }
  return { reply: null, status: null, error: lastErr };
}

// opts.bitmapChunk : demande le bitmap complet des trous (cibles 'mb=1'). Les
// cibles plus anciennes ignorent ces deux octets et répondent comme avant.
// opts.quietMs : silence avant une nouvelle tentative. Après un timeout, la
// réponse peut encore arriver (délai de réponse, écoute avant émission, flush) :
// relancer aussitôt la fait entrer en collision avec la requête suivante.
async function getOtaStatusBinary(targetFullKeyHex, maxAttempts = 2, timeoutMs = 4000, opts = {}) {
  const statusPayload = opts.bitmapChunk
    ? Uint8Array.of(0x01, opts.bitmapChunk & 0xff)
    : new Uint8Array();
  let lastErr = null;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    let res = await client.sendOtaBinaryCmd(
      targetFullKeyHex,
      OTA_BIN_OP.STATUS,
      statusPayload,
      true,
      timeoutMs,
      250
    );
    // ERR_CODE_TABLE_FULL (code=3) : la file TX du companion est pleine — le
    // STATUS de checkpoint est soumis au pic de remplissage, juste après le
    // dernier chunk du lot. Condition purement locale : on attend le drain et
    // on resoumet sans consommer de tentative radio. Ce délai laisse aussi le
    // chunk-frontière atterrir et le gel flash de la cible se terminer avant
    // que le STATUS ne parte en l'air.
    for (let busy = 0; busy < 4 && isCompanionTableFull(res.error); busy += 1) {
      otaBusyStats.events += 1;
      otaBusyStats.sleepMs += 90 + (60 * busy);
      await sleep(90 + (60 * busy));
      res = await client.sendOtaBinaryCmd(
        targetFullKeyHex,
        OTA_BIN_OP.STATUS,
        statusPayload,
        true,
        timeoutMs,
        250
      );
    }
    if (!res.error) {
      return { reply: res.replyText, status: parseOtaStatus(res.replyText), error: null };
    }
    lastErr = res.error;
    if (attempt + 1 < maxAttempts) await sleep(opts.quietMs ?? (150 * (attempt + 1)));
  }
  return { reply: null, status: null, error: lastErr };
}

function isOkOtaReply(text) {
  return String(text || "").trim().toLowerCase().startsWith("ok");
}

// ERR_CODE_TABLE_FULL (code=3) au nettoyage : à l'annulation, la file TX du
// companion est encore pleine des derniers chunks. Abandonner aussitôt laissait
// la session ouverte côté cible (horloge OTA, anti-rejeu en avance) ; on attend
// le drain, quelques secondes au pire en SF8, sans consommer de tentative radio.
const OTA_CLEANUP_BUSY_BUDGET_MS = 12000;

async function retryWhileCompanionBusy(send, errorOf) {
  const deadline = performance.now() + OTA_CLEANUP_BUSY_BUDGET_MS;
  let res = await send();
  for (let busy = 0;
       isCompanionTableFull(errorOf(res)) && performance.now() < deadline;
       busy += 1) {
    await sleep(Math.min(1000, 250 + (150 * busy)));
    res = await send();
  }
  return res;
}

async function abortTargetOtaSession(targetHex, targetFullKeyHex = "", reason = "reset") {
  const cleanFull = normalizeHex(targetFullKeyHex || "");
  const cleanTarget = normalizeHex(targetHex || "");

  appendLog(`OTA cleanup (${reason}): tentative de remise à zéro de la session cible.`);
  otaTargetCleanup.abortAttempted = true;

  if (cleanFull.length >= 64) {
    try {
      const binRes = await retryWhileCompanionBusy(
        () => client.sendOtaBinaryCmd(cleanFull, OTA_BIN_OP.ABORT, new Uint8Array(), true, 6000, 400),
        (r) => r.error
      );
      if (!binRes.error && isOkOtaReply(binRes.replyText)) {
        appendLog(`OTA cleanup (${reason}): abort binaire confirmé.`);
        otaTargetCleanup.abortConfirmed = true;
        return true;
      }
      appendLog(
        `OTA cleanup (${reason}): abort binaire non confirmé`
        + `${binRes.error ? ` (${binRes.error})` : ` (${String(binRes.replyText || "").trim() || "réponse vide"})`}.`
      );
    } catch (e) {
      appendLog(`OTA cleanup (${reason}): exception abort binaire (${e.message}).`);
    }
  }

  if (cleanTarget.length >= 12) {
    try {
      const textRes = await retryWhileCompanionBusy(
        () => client.sendRepeaterCmdAndWaitReply(cleanTarget, "ota abort", 8),
        (r) => r.error
      );
      if (!textRes.error && isOkOtaReply(textRes.reply)) {
        appendLog(`OTA cleanup (${reason}): abort texte confirmé.`);
        otaTargetCleanup.abortConfirmed = true;
        return true;
      }
      appendLog(
        `OTA cleanup (${reason}): abort texte non confirmé`
        + `${textRes.error ? ` (${textRes.error})` : ` (${String(textRes.reply || "").trim() || "réponse vide"})`}.`
      );
    } catch (e) {
      appendLog(`OTA cleanup (${reason}): exception abort texte (${e.message}).`);
    }
  }

  appendLog(`OTA cleanup (${reason}): remise à zéro non confirmée.`);
  return false;
}

async function sendRemoteReboot(targetHex) {
  if (!targetHex) {
    appendLog("Erreur: Pas de cible sélectionnée");
    return { error: true, message: "No target selected" };
  }

  try {
    const fullKey = await client.resolveTargetFullKeyForBinary(targetHex);
    // Meme regle que pour l'OTA : la commande suit le out_path memorise, donc
    // on l'impose en direct avant d'emettre quoi que ce soit.
    if (ui.forceDirectPath?.checked && fullKey) {
      await forceDirectPathToTarget(fullKey, "reboot");
    }

    const password = String(ui.targetPassword?.value || "").trim();
    if (password.length > 0) {
      appendLog("Tentative de login...");
      if (!fullKey) {
        throw new Error("Impossible de résoudre la clé complète de la cible. Renseigne la clé 64 hex.");
      }
      // Recuperation de chemin comme pour l'OTA : un login sans reponse sur une
      // route perimee est indiscernable d'un mot de passe refuse.
      const loginRes = await loginWithPathRecovery(fullKey, password);
      if (!loginRes.ok) {
        throw new Error(`Authentification échouée: ${loginRes.error}`);
      }
      appendLog(`Login OK${loginRes.is_admin ? " (admin)" : ""}`);
    }

    appendLog(`Envoi de la commande reboot à ${targetHex}...`);
    await reassertDirectPath("reboot");
    const sendErr = await retryWhileCompanionBusy(
      () => client.sendRepeaterCmdNoReply(targetHex, "reboot"),
      (e) => e
    );
    if (sendErr) {
      throw new Error(`commande reboot non émise par le companion (${sendErr})`);
    }
    appendLog(`Reboot envoyé avec succès à ${targetHex}`);
    return { error: false };
  } catch (e) {
    const msg = e.message || String(e);
    appendLog(`Erreur lors du reboot: ${msg}`);
    return { error: true, message: msg };
  } finally {
    try {
      await restoreTargetContactPath();
    } catch (pathErr) {
      appendLog(`Warning: restauration du chemin apres reboot echouee (${pathErr.message}).`);
    }
  }
}

// Contrôles de l'image qui dépendent de la réponse START, communs aux deux
// transports. Tout repose sur des champs OPTIONNELS : une cible qui ne les
// annonce pas (firmware déjà déployé) passe comme avant.
async function checkImageAgainstStartReply(startReply, firmwareVariants) {
  const rawImage = firmwareVariants?.raw?.bytes || null;

  // 'gz=0' sans 'vtor=' : ESP32 sans décompresseur, qui ne démarre qu'une
  // image d'application (magic 0xE9). Une cible RP2040 annonce toujours
  // 'vtor=' et peut aussi annoncer gz=0 (dual OTA : le shim copie l'image
  // brute) ; sa disposition est vérifiée par le contrôle 'vtor=' à part.
  const reply = String(startReply || "");
  if (/\bgz=0\b/.test(reply) && !/\bvtor=[0-9a-f]{8}\b/i.test(reply)
      && rawImage && rawImage[0] !== ESP32_IMAGE_MAGIC) {
    throw new Error(
      "Image refusée : la cible est un ESP32 (gz=0) mais le fichier n'est pas une image "
      + `d'application ESP32 (premier octet 0x${rawImage[0].toString(16).padStart(2, "0")}, 0xE9 attendu).`
    );
  }

  // Identité de carte : 'board=<id>' côté cible, marqueur 'MCOTA-BOARD:<id>'
  // dans l'image. On ne bloque que si les deux sont connus et diffèrent.
  const id = compareBoardIdentity(startReply, rawImage);
  if (id.verdict === "match") {
    appendLog(`Carte : cible « ${id.target} », image « ${id.image} » — identiques.`);
    return id;
  }
  if (id.verdict === "unknown" && id.target && rawImage && !id.image) {
    // La cible sait s'identifier, donc son firmware embarque l'OTA LoRa et son
    // marqueur ; l'image n'en a pas. Soit elle date d'avant le marqueur (retour
    // arrière légitime), soit c'est un build SANS récepteur OTA LoRa : rien ne
    // permet de trancher, donc pas de blocage, mais l'avertissement est net.
    appendLog(
      `ATTENTION : la cible annonce la carte « ${id.target} » mais l'image ne porte aucun marqueur MCOTA-BOARD. `
      + "C'est soit un firmware antérieur au marqueur, soit un build sans OTA LoRa : dans les deux cas la carte "
      + "n'est pas vérifiable, et après ce flash le nœud peut ne plus être joignable en OTA LoRa."
    );
    return id;
  }
  if (id.verdict === "unknown") {
    appendLog(
      "Carte : identité non vérifiable ("
      + `cible ${id.target ? `« ${id.target} »` : "non annoncée (firmware sans 'board=')"}, `
      + `image ${id.image ? `« ${id.image} »` : (rawImage ? "sans marqueur MCOTA-BOARD" : "forme brute indisponible")}`
      + ") — vérifie toi-même que le firmware correspond à la carte."
    );
    return id;
  }
  appendLog(`ATTENTION : image construite pour la carte « ${id.image} », la cible annonce « ${id.target} ».`);
  const override = await showConfirm(
    `Cette image est construite pour la carte « ${id.image} », mais la cible annonce « ${id.target} ». `
    + "Une image d'une autre carte peut rendre le nœud injoignable (récupération par USB uniquement). "
    + "Envoyer quand même ?"
  );
  if (!override) {
    throw new Error(
      `Image refusée : carte de l'image « ${id.image} » différente de celle de la cible « ${id.target} ». `
      + "Choisis le firmware de la bonne carte."
    );
  }
  // La cible contrôle elle aussi le marqueur de l'image qu'elle reçoit et la
  // refuserait ('Err - wrong image: board …') : la dérogation lui est transmise
  // avec le BEGIN ('anyboard'). Elle n'existe que sur les firmwares qui annoncent
  // 'board=', les seuls pour lesquels on arrive ici.
  appendLog("Dérogation : envoi confirmé par l'utilisateur malgré la différence de carte (BEGIN avec 'anyboard').");
  return { ...id, overridden: true };
}

// Erreur « cible muette » : rien ne dit que la session est invalide, seulement
// que les réponses n'arrivent plus. On la laisse ouverte côté cible pour qu'une
// relance reprenne à l'offset atteint au lieu de tout renvoyer.
function otaSilentTargetError(message) {
  const err = new Error(message);
  err.otaKeepSession = true;
  return err;
}

function noteOtaSessionLeftOpen() {
  otaTargetCleanup.sessionLeftOpen = true;
  appendLog(
    "Cible muette (timeouts, aucune réponse invalide) : session OTA laissée ouverte, sans ABORT. "
    + "Relance l'OTA avec le même fichier pour reprendre à l'offset atteint ; "
    + "la cible referme d'elle-même une session restée sans suite (environ 5 min)."
  );
}

// Le preset temporaire expire tout seul : si le transfert restant ne tient pas
// dans le temps qui reste, autant le savoir avant qu'il ne s'interrompe.
function warnIfTempRadioTooShort(params, remainingBytes, chunkSize) {
  if (!params?.tempRadioEndsAtMs || !params.tempRadioPreset) return;
  const estSec = estimateOtaTransferSeconds(remainingBytes, chunkSize, params.tempRadioPreset);
  const leftSec = (params.tempRadioEndsAtMs - performance.now()) / 1000;
  if (estSec && estSec > leftSec) {
    appendLog(
      `ATTENTION : transfert estimé à ~${formatDuration(estSec)} pour ${formatByteCount(remainingBytes)}, `
      + `mais le preset temporaire de la cible expire dans ~${formatDuration(Math.max(0, leftSec))}. `
      + "S'il expire en route, relance l'OTA avec une durée plus longue : la session reprendra."
    );
  }
}

async function runBinaryOta(params) {
  const {
    targetHex,
    targetFullKeyHex,
    firmwareVariants,
    chunkSizeInput,
    ackEveryInput,
    noAckGapMs,
    checkpointTimeoutMs,
    statusTimeoutMs,
    radioProfile,
  } = params;
  let firmware = params.firmware;
  let firmwareMd5 = params.firmwareMd5;

  if (chunkSizeInput < 16 || chunkSizeInput > OTA_BINARY_MAX_CHUNK) {
    throw new Error(`chunk_size doit être entre 16 et ${OTA_BINARY_MAX_CHUNK} en mode binaire`);
  }
  if (ackEveryInput < 1 || ackEveryInput > 64) {
    throw new Error("ack_every doit être entre 1 et 64");
  }
  if (!firmware || firmware.length === 0) {
    throw new Error("firmware vide");
  }
  if (!/^[0-9a-f]{32}$/i.test(String(firmwareMd5 || ""))) {
    throw new Error("md5 firmware invalide");
  }

  let fwSize = firmware.length;
  let chunkSize = Math.min(chunkSizeInput, OTA_BINARY_MAX_CHUNK);
  // En binaire, le firmware supprime tous les ACK d'écriture : la cadence des
  // checkpoints STATUS est purement côté client, donc adaptable en cours de
  // route sans renégocier le BEGIN.
  // Avec le staging 16 Ko de la cible, les checkpoints obligatoires tombent
  // tous les ~124 chunks : le plafond d'ack doit pouvoir monter au-delà pour
  // que la cadence soit dictée par les frontières de flush, pas par le compte.
  const ACK_EVERY_MAX = 128;
  const ACK_EVERY_MIN = 2; // jamais 1 : un STATUS par chunk effondre le débit
  let ackEvery = Math.max(ACK_EVERY_MIN, ackEveryInput);
  let ackEveryCeiling = ACK_EVERY_MAX;
  let cleanCheckpoints = 0;
  let totalChunks = Math.ceil(fwSize / chunkSize);

  // Bascule sur la forme (gzip ou brute) que la cible sait consommer, connue
  // après la réponse START ('gz=') ou déduite de la taille en reprise.
  const applyFirmwareVariant = (variant, why) => {
    if (!variant) return;
    if (firmware !== variant.bytes) {
      firmware = variant.bytes;
      firmwareMd5 = variant.md5;
      fwSize = firmware.length;
      totalChunks = Math.ceil(fwSize / chunkSize);
    }
    appendLog(`Firmware retenu: ${variant.format} ${fwSize} bytes (md5=${firmwareMd5}) [${why}]`);
  };

  appendLog(`Transport: binary req`);
  appendLog(`Firmware: ${fwSize} bytes (md5=${firmwareMd5})`);
  appendLog(`Chunk size: ${chunkSize} bytes (${totalChunks} chunks)`);
  appendLog(`Ack every: ${ackEvery} chunk(s) (adaptatif ${ACK_EVERY_MIN}..${ACK_EVERY_MAX})`);
  appendLog("Checkpoint mode: status");
  if (radioProfile) {
    appendLog(
      `Radio profile: BW=${radioProfile.bwKhz.toFixed(1)}kHz SF=${radioProfile.sf} `
      + `CR=${radioProfile.cr} factor=${radioProfile.airFactor.toFixed(2)}`
    );
  }

  const tStart = performance.now();
  const statusTimeout = Math.max(500, Number(statusTimeoutMs) || 4000);
  const quickStatusTimeout = Math.max(450, Math.min(2000, Math.round(statusTimeout * 0.55)));
  // START change l'état de la cible. Une absence de réponse est donc ambiguë :
  // la requête peut avoir été appliquée alors que seul le retour radio a été
  // perdu. Sa fenêtre suit le profil radio et reste assez longue pour un flood.
  const startTimeout = clamp(Math.max(12000, Math.round(statusTimeout * 2.5)), 12000, 30000);
  const sendStart = () => client.sendOtaBinaryCmd(
    targetFullKeyHex,
    OTA_BIN_OP.START,
    new Uint8Array(),
    true,
    startTimeout,
    750
  );

  // La cible gèle sa flash à chaque flush de son tampon de staging : les chunks
  // arrivant pendant ce gel sont perdus. Une pause côté client ne suffit pas
  // (elle suspend l'alimentation de la file du companion, pas l'antenne). On
  // force donc un checkpoint à chaque frontière de bloc : le client se tait,
  // la file se draine, et le seul paquet en vol pendant le gel (le STATUS)
  // survit dans le FIFO du SX1262. Les firmwares récents mettent en tampon RAM
  // 16 Ko et annoncent leur taille de bloc via 'blk=' dans la réponse START ;
  // 4096 (le tampon interne de l'Updater) reste le défaut sûr.
  let targetFlushBlock = 4096;
  let offset = 0;
  let chunkIndex = 0;
  let chunksSinceAck = 0;
  let chunkWriteAttempts = 0;
  let chunkWriteFailures = 0;
  let chunkServerRejects = 0;
  let lastProgressPct = -1;
  const writeMaxRetries = 3;
  const checkpointMaxRetries = 10;
  let shouldCleanupTargetOta = false;
  let resuming = false;

  // Instrumentation : où part le temps ? (résumé loggé en fin de transfert)
  let writeRttSumMs = 0;
  let writeRttCount = 0;
  let writeRttMaxMs = 0;
  let checkpointSumMs = 0;
  let checkpointCount = 0;
  let feedGapSleepMs = 0;
  let repairedChunks = 0;
  let repairedBytes = 0;
  let repairSendFailures = 0;
  let classicReplayChunks = 0;
  let classicReplayBytes = 0;
  let resyncEvents = 0;
  let selectiveNackCapability = null;
  // 'mb=1' dans la réponse START : la cible sait répondre au STATUS par un
  // bitmap complet des trous. Annoncé seulement par les firmwares récents.
  let bitmapCapable = false;
  const statusOpts = () => (bitmapCapable
    ? { bitmapChunk: chunkSize, quietMs: OTA_STATUS_QUIET_MS }
    : { quietMs: OTA_STATUS_QUIET_MS });
  // Seuls les octets déjà envoyés (< sentEnd) peuvent être des trous : une
  // cible 'mb=1' qui vient de valider un bloc décrit déjà le bloc suivant,
  // vide puisqu'on ne l'a pas encore émis. Le « réparer » ferait passer tout
  // le reste du transfert par la boucle de réparation.
  const clampMissing = (list, sentEnd = fwSize) => {
    const end = Math.min(sentEnd, fwSize);
    return (list || [])
      .filter((r) => r.off >= 0 && r.off < end && r.len > 0)
      .map((r) => ({ off: r.off, len: Math.min(r.len, end - r.off) }));
  };
  const sameRanges = (a, b) => a.length === b.length
    && a.every((r, i) => r.off === b[i].off && r.len === b[i].len);
  otaBusyStats.events = 0;
  otaBusyStats.sleepMs = 0;

  // Réémission ciblée des trous annoncés par la cible via 'miss=' (NACK
  // sélectif) : envois no-reply comme le flux principal, la confirmation
  // passe par le STATUS suivant. Backpressure code=3 gérée comme dans la
  // boucle principale.
  const resendMissingRanges = async (missing) => {
    for (const range of missing) {
      let missOff = range.off;
      let left = range.len;
      const rangeChunks = Math.ceil(range.len / chunkSize);
      appendLog(
        `NACK: renvoi ${range.off}..${range.off + range.len - 1} `
        + `(${range.len} octets, ${rangeChunks} chunk(s))`
      );
      while (left > 0 && !otaCancelRequested) {
        const n = Math.min(chunkSize, left);
        const payload = concatBytes(
          u32ToBytesLE(missOff),
          Uint8Array.of(n & 0xff),
          firmware.subarray(missOff, missOff + n)
        );
        const busyDeadlineMs = performance.now() + Math.max(8000, (Number(checkpointTimeoutMs) || 1500) * 4);
        let busyWaits = 0;
        for (;;) {
          chunkWriteAttempts += 1;
          const res = await client.sendOtaBinaryCmd(
            targetFullKeyHex,
            OTA_BIN_OP.WRITE,
            payload,
            false,
            250,
            100
          );
          if (!res.error) {
            repairedChunks += 1;
            repairedBytes += n;
            break;
          }
          const isLocalBusy = isCompanionTableFull(res.error);
          if (isLocalBusy && performance.now() < busyDeadlineMs) {
            // File pleine : le chunk n'est pas parti, ce n'est pas une tentative.
            chunkWriteAttempts -= 1;
            busyWaits += 1;
            const busySleep = otaBusyRetryDelay(noAckGapMs, busyWaits);
            otaBusyStats.events += 1;
            otaBusyStats.sleepMs += busySleep;
            await sleep(busySleep);
            continue;
          }
          chunkWriteFailures += 1;
          repairSendFailures += 1;
          appendLog(`NACK: échec du renvoi à ${missOff} (${n} octets): ${res.error}`);
          break; // perte locale non-busy : le STATUS suivant re-listera ce trou
        }
        missOff += n;
        left -= n;
        if (noAckGapMs > 0) await sleep(noAckGapMs);
      }
    }
    return !otaCancelRequested;
  };

  // Détection de stagnation : si les checkpoints resynchronisent en boucle sans
  // que le serveur avance (lien asymétrique), on abandonne au lieu de tourner
  // indéfiniment.
  let lastResyncOffset = -1;
  let resyncStalls = 0;
  const noteResync = (localOffset, newOffset, source, statusReply = "") => {
    const replayBytes = Math.max(0, localOffset - newOffset);
    const replayChunks = estimateRejectedChunks(localOffset, newOffset, chunkSize);
    resyncEvents += 1;
    classicReplayBytes += replayBytes;
    classicReplayChunks += replayChunks;
    resyncStalls = newOffset <= lastResyncOffset ? resyncStalls + 1 : 0;
    lastResyncOffset = newOffset;
    appendLog(
      `Rejeu classique (${source}): client=${localOffset}, cible=${newOffset}, `
      + `recul=${replayBytes} octets (~${replayChunks} chunk(s)); `
      + `cumul=${classicReplayChunks} chunk(s) sur ${resyncEvents} resync`
    );
    if (statusReply) appendLog(`Status brut (${source}): ${statusReply}`);
    if (resyncStalls >= 5) {
      throw new Error(`OTA bloquée: resynchronisations répétées sans progression à l'offset ${newOffset}`);
    }
  };

  updateLiveMetrics("binary_req", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);

  try {
    let startRes = await sendStart();

    // Ne pas conclure « binaire non supporté » sur la première réponse perdue.
    // Rejouer START est sûr : une cible déjà armée répond "already running",
    // puis le chemin de réconciliation ci-dessous reprend ou réinitialise la
    // session. Cela transforme le classique « ça marche au deuxième clic » en
    // récupération automatique dans le même lancement.
    if (startRes.error?.startsWith("timeout waiting binary reply")) {
      const waitedMs = Number(startRes.waitMs) || startTimeout;
      appendLog(
        `START binaire sans réponse après ${(waitedMs / 1000).toFixed(1)}s `
        + `(route ${startRes.routeFlood ? "flood" : "directe"}) — nouvelle tentative…`
      );
      await sleep(1500);
      startRes = await sendStart();
    }

    if (startRes.error) {
      if (startRes.error.startsWith("timeout waiting binary reply")) {
        const waitedMs = Number(startRes.waitMs) || startTimeout;
        appendLog(
          `Binary OTA non disponible après deux START sans réponse `
          + `(dernière attente ${(waitedMs / 1000).toFixed(1)}s).`
        );
        return null;
      }
      throw new Error(`Start OTA failed (binary): ${startRes.error}`);
    }

    let startReply = String(startRes.replyText || "");
    if (!isOkOtaReply(startReply)) {
      const low = startReply.toLowerCase();
      if (low.includes("already running")) {
        const st = await getOtaStatusBinary(targetFullKeyHex, 2, statusTimeout);
        let resumeVariant = (st.status && st.status.done <= st.status.total)
          ? matchFirmwareVariantBySize(firmwareVariants, st.status.total)
          : null;
        if (!resumeVariant && st.status && st.status.total === fwSize && st.status.done <= fwSize) {
          resumeVariant = { bytes: firmware, md5: firmwareMd5, format: "forme courante" };
        }
        if (resumeVariant) {
          applyFirmwareVariant(resumeVariant, "reprise de session");
          offset = st.status.done;
          chunkIndex = Math.floor(offset / chunkSize);
          resuming = true;
          const statusBlk = /blk=(\d+)/.exec(String(st.reply || ""));
          if (statusBlk) {
            targetFlushBlock = Math.max(1024, Number.parseInt(statusBlk[1], 10) || 4096);
          }
          if (st.status.selectiveNack) {
            selectiveNackCapability = true;
            ackEveryCeiling = ACK_EVERY_MAX;
            appendLog(
              `NACK sélectif: session reprise, checkpoints limités aux frontières `
              + `de ${targetFlushBlock} octets.`
            );
          }
          appendLog(`Reprise de session OTA à l'offset ${offset}/${fwSize}`);
        } else {
          appendLog(
            `Binary OTA: session précédente incompatible, reset requis`
            + `${st.error ? ` (${st.error})` : st.reply ? ` (${st.reply})` : ""}.`
          );
          const resetOk = await abortTargetOtaSession(targetHex, targetFullKeyHex, "restart binary");
          if (!resetOk) {
            throw new Error(
              `Start OTA failed (binary): ${startReply}`
              + `${st.error ? `; ${st.error}` : st.reply ? `; status=${st.reply}` : ""}`
            );
          }
          startRes = await sendStart();
          if (startRes.error) {
            throw new Error(`Start OTA failed after abort (binary): ${startRes.error}`);
          }
          startReply = String(startRes.replyText || "");
          if (!isOkOtaReply(startReply)) {
            throw new Error(`Start OTA failed after abort (binary): ${startReply}`);
          }
        }
      } else if (low.includes("unknown") || low.includes("unsupported")) {
        appendLog("Binary OTA unsupported by target.");
        return null;
      } else {
        throw new Error(`Start OTA failed (binary): ${startReply}`);
      }
    }

    shouldCleanupTargetOta = true;

    {
      const blkMatch = /blk=(\d+)/.exec(startReply);
      if (blkMatch) {
        targetFlushBlock = Math.max(1024, Number.parseInt(blkMatch[1], 10) || 4096);
        appendLog(
          `Bloc de flush cible: ${targetFlushBlock} octets `
          + `(checkpoint obligatoire ~tous les ${Math.floor(targetFlushBlock / chunkSize)} chunks)`
        );
      }

      if (/\bnack=miss\b/.test(startReply)) {
        selectiveNackCapability = true;
        ackEveryCeiling = ACK_EVERY_MAX;
        cleanCheckpoints = 0;
        appendLog(
          `NACK sélectif: support annoncé dès START; checkpoints limités aux frontières `
          + `de ${targetFlushBlock} octets.`
        );
      }

      if (/\bmb=1\b/.test(startReply) && chunkSize <= 255) {
        bitmapCapable = true;
        appendLog("Bitmap des trous: supporté par la cible (liste exhaustive, fin de bloc comprise).");
      }

      // 'vtor=' : disposition flash de la cible. Une image liée pour une autre
      // disposition ne démarrerait pas ; on la refuse avant d'envoyer quoi que
      // ce soit (la cible la refuserait aussi, mais seulement après réception).
      const vtorMatch = /\bvtor=([0-9a-f]{8})\b/i.exec(startReply);
      const rawImage = firmwareVariants?.raw?.bytes;
      if (vtorMatch && rawImage) {
        const targetVtor = Number.parseInt(vtorMatch[1], 16) >>> 0;
        const imageVtor = rp2040ImageVectorTable(rawImage);
        // Firmware du 18/10 (1re version de ce contrôle) : il annonçait l'adresse
        // de la copie RAM de la table des vecteurs, et refuse donc toute image
        // dès ses premiers octets. Inutile d'envoyer : seul un flash hors LoRa
        // (flasheur ESP32 ou USB) peut le remplacer.
        if (targetVtor >= 0x20000000 && targetVtor < 0x30000000) {
          throw new Error(
            `La cible annonce vtor=${vtorMatch[1]} (adresse en RAM) : son firmware a un défaut `
            + "qui lui fait refuser toute image par OTA LoRa. Mets-la à jour une fois hors LoRa "
            + "(flasheur ESP32 : stage1 puis stage2, ou USB) avec un firmware corrigé."
          );
        }
        if (imageVtor !== targetVtor) {
          throw new Error(
            `Image incompatible avec la cible : image ${describeRp2040Layout(imageVtor)}, `
            + `cible ${describeRp2040Layout(targetVtor)}. Envoie le build correspondant à la cible.`
          );
        }
        appendLog(`Disposition flash: ${describeRp2040Layout(targetVtor)}, identique pour l'image.`);
      }
    }

    // En reprise, la réponse est "already running" et n'annonce rien : l'image
    // a déjà été contrôlée au lancement qui a ouvert la session.
    let anyBoard = false;
    if (!resuming) {
      anyBoard = Boolean((await checkImageAgainstStartReply(startReply, firmwareVariants)).overridden);
    }

    if (startRes.routeFlood !== undefined) {
      appendLog(
        `Route vers la cible: ${startRes.routeFlood
          ? "FLOOD (chemin direct inconnu — les réponses de la cible gardent le délai standard de 300ms !)"
          : "directe"}`
      );
    }

    if (!resuming) {
      const chosen = chooseFirmwareVariant(startReply, firmwareVariants);
      if (chosen) {
        applyFirmwareVariant(chosen, targetSupportsGzip(startReply) ? "cible avec décompression" : "cible gz=0, bin brut");
      }
    }

    warnIfTempRadioTooShort(params, fwSize - offset, chunkSize);

    // En reprise, le BEGIN a déjà été accepté par la session en cours : le
    // renvoyer répondrait "already running" et ferait échouer l'OTA (y compris
    // à offset 0).
    if (!resuming) {
      const md5Bytes = hexToBytes(firmwareMd5);
      if (md5Bytes.length !== 16) {
        throw new Error("md5 firmware invalide (taille)");
      }
      // Bit 7 de l'octet ack_every = 'anyboard' (dérogation au contrôle de carte
      // de la cible). ack_every vaut 1..64 : le bit n'a jamais été émis avant.
      const beginPayload = concatBytes(
        u32ToBytesLE(fwSize),
        Uint8Array.of((ackEvery & 0x7f) | (anyBoard ? OTA_BEGIN_ANY_BOARD : 0)),
        md5Bytes
      );
      const sendBegin = () => client.sendOtaBinaryCmd(
        targetFullKeyHex,
        OTA_BIN_OP.BEGIN,
        beginPayload,
        true,
        8000,
        500
      );
      let beginRes = await sendBegin();
      if (beginRes.error?.startsWith("timeout waiting binary reply")) {
        // Le BEGIN a pu être appliqué et seule sa réponse perdue : on demande
        // avant de le renvoyer, un second BEGIN sur une session active
        // échouerait ("already running").
        await sleep(OTA_STATUS_QUIET_MS);
        const st = await getOtaStatusBinary(targetFullKeyHex, 3, statusTimeout, { quietMs: OTA_STATUS_QUIET_MS });
        if (st.status && st.status.total === fwSize) {
          appendLog("BEGIN sans réponse mais appliqué (confirmé par STATUS).");
          beginRes = { replyText: "OK - OTA begin" };
        } else if (/\barmed\b/i.test(String(st.reply || ""))) {
          appendLog("BEGIN perdu (cible encore armée) : nouvel envoi…");
          beginRes = await sendBegin();
        }
      }
      if (beginRes.error) {
        throw new Error(`OTA begin failed (binary): ${beginRes.error}`);
      }
      if (!isOkOtaReply(beginRes.replyText)) {
        const rep = String(beginRes.replyText || "");
        const low = rep.toLowerCase();
        if (low.includes("unsupported") || low.includes("unknown")) {
          appendLog("Binary OTA begin unsupported by target.");
          return null;
        }
        throw new Error(`OTA begin failed (binary): ${rep}`);
      }
    }

    // Pacing adaptatif de l'alimentation, par recherche de la frontière code=3.
    //
    // La file TX du companion se draine à un débit fixe (~48 ms/paquet, mécanique
    // interne invariante). Le plancher (airtime pur) ne s'atteint QUE si la file
    // n'est jamais vide — donc si le client alimente au moins aussi vite que le
    // drain, ce qui implique de toucher code=3 de temps en temps. code=3 n'est
    // PAS l'ennemi : un companion inactif l'est (airtime perdu, jamais rattrapé).
    //
    // La courbe est asymétrique : sous le drain, la file reste pleine et code=3
    // cadence (léger surcoût de RTT ratés) ; AU-DESSUS du drain, la file se vide
    // et l'idle explose (falaise). Comme code=3 tombe à zéro *à la fois* au drain
    // exact et au-dessus, on ne peut pas distinguer les deux — on vise donc juste
    // EN DESSOUS : toute fenêtre sans aucun code=3 = risque d'idle -> on raccourcit
    // le gap ; une fenêtre trop congestionnée -> on l'allonge ; entre les deux, on
    // tient. Converge juste sous le débit de drain, quel que soit le preset.
    //
    // (Le NACK sélectif a supprimé les checkpoints fréquents qui servaient de
    // purge implicite de la file, d'où ce pacing explicite.)
    const GAP_MIN_MS = 4;
    const GAP_MAX_MS = 120;
    const PACE_WINDOW = 24;
    let dynamicGapMs = noAckGapMs;
    let paceWindowCount = 0;
    let paceWindowCongested = 0;

    while (offset < fwSize) {
      if (otaCancelRequested) {
        // Abort confirmé (avec retry et fallback texte) : un ABORT perdu
        // laisserait la session cible armée et son profil horloge OTA actif.
        await abortTargetOtaSession(targetHex, targetFullKeyHex, "annulation");
        shouldCleanupTargetOta = false;
        throw new Error("OTA annulée.");
      }

      // Never straddle a staging boundary. If the preceding block has a hole,
      // the target cannot flush it yet and would otherwise have to discard the
      // tail of this chunk in the following block, causing a small classic
      // rewind even after a successful selective repair.
      const bytesToFlushBoundary = targetFlushBlock - (offset % targetFlushBlock);
      const chunkLen = Math.min(chunkSize, fwSize - offset, bytesToFlushBoundary);
      const chunk = firmware.subarray(offset, offset + chunkLen);
      const isLastChunk = offset + chunkLen >= fwSize;
      const crossesFlushBoundary =
        Math.floor((offset + chunkLen) / targetFlushBlock) !== Math.floor(offset / targetFlushBlock);
      const checkpointDue = crossesFlushBoundary
        || (selectiveNackCapability !== true && chunksSinceAck + 1 >= ackEvery)
        || isLastChunk;
      const writePayload = concatBytes(
        u32ToBytesLE(offset),
        Uint8Array.of(chunkLen & 0xff),
        chunk
      );

      const writeOffset = offset;
      const writeStartMs = performance.now();
      let writeOk = false;
      let failure = "write failed";

      // ERR_CODE_TABLE_FULL (code=3) : la file TX du companion est pleine —
      // contrôle de flux purement local, elle se draine à ~48 ms/paquet émis.
      // Ces attentes ne consomment PAS de tentative radio : elles sont bornées
      // par une échéance murale, sinon un lot long (ack adaptatif élevé) fait
      // échouer le transfert alors que ni la radio ni la cible ne sont en
      // cause (vu sur le terrain : abort à ack=48 avec cible parfaitement en
      // phase).
      const busyDeadlineMs = writeStartMs + Math.max(8000, (Number(checkpointTimeoutMs) || 1500) * 4);
      let busyWaits = 0;
      let attempt = 0;
      let writeStatusSilent = false;

      while (!otaCancelRequested) {
        chunkWriteAttempts += 1;
        const attemptStartMs = performance.now();
        const writeRes = await client.sendOtaBinaryCmd(
          targetFullKeyHex,
          OTA_BIN_OP.WRITE,
          writePayload,
          false,
          250,
          100
        );
        if (!writeRes.error) {
          const rtt = performance.now() - attemptStartMs;
          writeRttSumMs += rtt;
          writeRttCount += 1;
          if (rtt > writeRttMaxMs) writeRttMaxMs = rtt;
          writeOk = true;
          break;
        }

        failure = writeRes.error || failure;

        const isLocalBusy = isCompanionTableFull(writeRes.error);
        if (isLocalBusy && performance.now() < busyDeadlineMs) {
          // Refus local « file pleine » : rien n'est parti sur l'air, donc pas
          // une tentative d'écriture (sinon les taux de rejet de fin d'OTA sont
          // dilués par le contrôle de flux).
          chunkWriteAttempts -= 1;
          busyWaits += 1;
          const busySleep = otaBusyRetryDelay(noAckGapMs, busyWaits);
          otaBusyStats.events += 1;
          otaBusyStats.sleepMs += busySleep;
          await sleep(busySleep);
          continue;
        }

        chunkWriteFailures += 1;
        updateLiveMetrics("binary_req", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);

        attempt += 1;
        const st = await getOtaStatusBinary(targetFullKeyHex, 1, quickStatusTimeout, statusOpts());
        throwIfWrongImage(st.reply);
        writeStatusSilent = Boolean(st.error);
        if (st.status && st.status.total === fwSize && st.status.done <= fwSize) {
          const srvOffset = st.status.done;
          if (srvOffset !== offset) {
            if (srvOffset < offset) {
              chunkServerRejects += estimateRejectedChunks(offset, srvOffset, chunkSize);
              noteResync(offset, srvOffset, "échec write", st.reply);
            } else {
              appendLog(`Serveur en avance (${srvOffset}/${fwSize}), rattrapage sans pénalité`);
            }
            offset = srvOffset;
            chunkIndex = Math.floor(offset / chunkSize);
            chunksSinceAck = 0;
            writeOk = true;
            break;
          }
          // Serveur en phase à notre offset : le chunk n'est jamais parti
          // (busy prolongé) ou s'est perdu en l'air — rejouable tel quel.
          // Le RTT du STATUS (~850 ms) a en plus laissé la file se drainer.
        }

        if (!st.error && isOtaSessionGoneReply(st.reply)) {
          // Réponse définitive : inutile de réessayer une écriture sans session.
          failure = `${failure}; la cible n'a plus de session OTA (${String(st.reply).trim()})`;
          break;
        }

        if (attempt < writeMaxRetries) {
          appendLog(`Retry write (binary) at offset ${offset} (${attempt}/${writeMaxRetries}): ${failure}`);
          await sleep(st.error ? OTA_STATUS_QUIET_MS : 120 * attempt);
          continue;
        }

        if (!st.error && st.reply) {
          failure = `${failure}; status=${st.reply}`;
        }
        break;
      }

      if (!writeOk) {
        if (otaCancelRequested) {
          await abortTargetOtaSession(targetHex, targetFullKeyHex, "annulation");
          shouldCleanupTargetOta = false;
          throw new Error("OTA annulée.");
        }
        const writeFailure = `OTA write failed (binary) at offset ${offset}: ${failure}`;
        throw writeStatusSilent ? otaSilentTargetError(writeFailure) : new Error(writeFailure);
      }

      if (offset === writeOffset) {
        offset += chunkLen;
        chunkIndex += 1;
        chunksSinceAck += 1;

        // Recherche de la frontière code=3 sur une fenêtre glissante. Zéro
        // congestion sur toute la fenêtre = on est au drain ou au-dessus (idle
        // possible) -> on raccourcit ; congestion majoritaire = on sature trop
        // -> on allonge ; entre les deux = point de fonctionnement, on tient.
        if (busyWaits > 0) paceWindowCongested += 1;
        if (++paceWindowCount >= PACE_WINDOW) {
          if (paceWindowCongested === 0) {
            dynamicGapMs = Math.max(GAP_MIN_MS, dynamicGapMs - 4);
          } else if (paceWindowCongested >= PACE_WINDOW * 0.5) {
            dynamicGapMs = Math.min(GAP_MAX_MS, dynamicGapMs + 3);
          }
          paceWindowCount = 0;
          paceWindowCongested = 0;
        }

        if (!checkpointDue && dynamicGapMs > 0) {
          // Le round-trip série (attente du msg_sent) et les attentes code=3
          // font déjà partie de l'intervalle : on ne dort que le reliquat, pas
          // en plus. Un chunk qui a busy-waité au-delà du gap ne dort donc pas.
          const gapLeft = dynamicGapMs - (performance.now() - writeStartMs);
          if (gapLeft > 0) {
            feedGapSleepMs += gapLeft;
            await sleep(gapLeft);
          }
        }
      } else {
        continue;
      }

      if (checkpointDue) {
        let checkpointOk = false;
        failure = "checkpoint status missing";
        const checkpointStartMs = performance.now();
        // Les cibles 'mb=1' écrivent le bloc complet en flash en répondant à ce
        // STATUS (plus en plein flux) : leur réponse peut prendre ce temps-là.
        const checkpointTimeout = Math.max(bitmapCapable ? 3000 : 1500, checkpointTimeoutMs, statusTimeout);
        // Vrai dès qu'une réponse REÇUE est inexploitable. Tant que la cible est
        // seulement muette, l'échec final ne referme pas la session.
        let checkpointBadReply = false;

        for (let attempt = 1; attempt <= checkpointMaxRetries; attempt += 1) {
          // Annulation pendant les essais de checkpoint (jusqu'à 10, plusieurs
          // secondes chacun) : le catch envoie l'ABORT, la session étant ouverte.
          if (otaCancelRequested) throw new Error("OTA annulée.");
          const st = await getOtaStatusBinary(targetFullKeyHex, 1, checkpointTimeout, statusOpts());
          throwIfWrongImage(st.reply);
          if (st.status && st.status.total === fwSize && st.status.done <= fwSize) {
            let srvDone = st.status.done;

            if (selectiveNackCapability === null) {
              selectiveNackCapability = st.status.selectiveNack;
              appendLog(selectiveNackCapability
                ? "NACK sélectif: support annoncé par la cible (nack=miss)."
                : "NACK sélectif: non annoncé par la cible; les pertes utiliseront le rejeu classique.");
            }

            // NACK sélectif : la cible a gardé les chunks arrivés après le(s)
            // trou(s) et nous liste les octets manquants — on ne réémet que
            // ça. Si la liste est vide ou absente (cible ancienne), on
            // retombe sur le rembobinage classique à 'done' ci-dessous.
            let missing = clampMissing(st.status.missing, offset);
            let lastReply = st.reply;
            let repairRounds = 0;
            let stalledRounds = 0;
            let statusLost = false;
            while (missing.length > 0 && repairRounds < OTA_REPAIR_MAX_ROUNDS && !otaCancelRequested) {
              repairRounds += 1;
              const holeBytes = missing.reduce((a, r) => a + r.len, 0);
              appendLog(
                `Réparation ciblée: ${missing.length} trou(s), ${holeBytes} octets `
                + `(round ${repairRounds}, done ${srvDone}/${fwSize}) | status=${lastReply}`
              );
              await resendMissingRanges(missing);
              // Confirmation aussi patiente qu'un checkpoint : un seul STATUS court
              // raté suffisait à faire renvoyer tout le bloc, alors que la cible
              // avait déjà l'essentiel des réparations.
              const st2 = await getOtaStatusBinary(
                targetFullKeyHex, OTA_REPAIR_STATUS_ATTEMPTS, checkpointTimeout, statusOpts());
              throwIfWrongImage(st2.reply);
              if (!(st2.status && st2.status.total === fwSize && st2.status.done <= fwSize)) {
                statusLost = true;
                failure = st2.error || (st2.reply ? `status=${st2.reply}` : "status perdu après réparation");
                if (!st2.error) checkpointBadReply = true;
                if (!st2.error && isOtaSessionGoneReply(st2.reply)) {
                  throw new Error(
                    `OTA checkpoint failed (binary) at offset ${offset}: la cible n'a plus de session OTA `
                    + `(${String(st2.reply).trim()}) — relance l'OTA depuis le début.`
                  );
                }
                break;
              }
              const newMissing = clampMissing(st2.status.missing, offset);
              // Progrès = la liste a changé. Comparer les octets totaux était faux
              // avec une liste plafonnée : une fois les premiers trous comblés,
              // les suivants apparaissent et le total peut remonter.
              const progressed = st2.status.done > srvDone || !sameRanges(newMissing, missing);
              srvDone = st2.status.done;
              missing = newMissing;
              lastReply = st2.reply;
              stalledRounds = progressed ? 0 : stalledRounds + 1;
              if (stalledRounds >= OTA_REPAIR_MAX_STALLS) break;  // repli sur le rembobinage
            }

            // STATUS de confirmation perdu : on ne rembobine pas pour autant (la
            // cible a sans doute reçu la plupart des réparations). On redemande
            // l'état au round de checkpoint suivant, qui relit les trous restants.
            if (statusLost) {
              if (attempt < checkpointMaxRetries) {
                appendLog(
                  `Retry checkpoint status (binary) après réparation at offset ${offset} `
                  + `(${attempt}/${checkpointMaxRetries}): ${failure}`
                );
                await sleep(OTA_STATUS_QUIET_MS);
              }
              continue;
            }

            // behind = des chunks ont réellement été perdus en l'air.
            // ahead  = le serveur avait déjà reçu ce qu'on croyait perdu (course
            //          entre chunks en vol et resync arrière) : c'est du progrès,
            //          aucune pénalité à appliquer.
            const behind = srvDone < offset;
            const ahead = srvDone > offset;
            if (behind) {
              chunkServerRejects += estimateRejectedChunks(offset, srvDone, chunkSize);
              noteResync(offset, srvDone, "checkpoint", lastReply);
            } else if (ahead) {
              appendLog(`Serveur en avance (${srvDone}/${fwSize}), rattrapage sans pénalité`);
            }
            offset = srvDone;
            chunkIndex = Math.floor(offset / chunkSize);
            chunksSinceAck = 0;
            checkpointOk = true;

            // ack_every adaptatif (AIMD borné) : pertes -> on divise par 2 et le
            // plafond descend d'un cran ; lien propre -> on remonte après 3
            // checkpoints propres, et le plafond lui-même se relève après 5
            // checkpoints propres consécutifs au plafond. Une perte RF sporadique
            // ne condamne donc plus la session (l'ancien plafond irréversible
            // faisait s'effondrer ack jusqu'à 1).
            if (selectiveNackCapability !== true) {
              if (behind) {
                cleanCheckpoints = 0;
                if (ackEvery > ACK_EVERY_MIN) {
                  ackEvery = Math.max(ACK_EVERY_MIN, Math.floor(ackEvery / 2));
                  ackEveryCeiling = Math.max(ACK_EVERY_MIN, Math.min(ackEveryCeiling, ackEvery * 2));
                  appendLog(`Ack adaptatif: réduit à ${ackEvery} (pertes, plafond ${ackEveryCeiling})`);
                }
              } else {
                cleanCheckpoints += 1;
                if (ackEvery < ackEveryCeiling) {
                  if (cleanCheckpoints >= 3) {
                    ackEvery = Math.min(ackEveryCeiling, ackEvery * 2);
                    cleanCheckpoints = 0;
                    appendLog(`Ack adaptatif: augmenté à ${ackEvery} (lien propre)`);
                  }
                } else if (ackEveryCeiling < ACK_EVERY_MAX && cleanCheckpoints >= 5) {
                  ackEveryCeiling = Math.min(ACK_EVERY_MAX, ackEveryCeiling * 2);
                  ackEvery = Math.min(ackEveryCeiling, ackEvery * 2);
                  cleanCheckpoints = 0;
                  appendLog(`Ack adaptatif: plafond relevé à ${ackEveryCeiling}, ack ${ackEvery}`);
                }
              }
            }
            break;
          }

          failure = st.error || (st.reply ? `status=${st.reply}` : "invalid status response");
          if (!st.error) checkpointBadReply = true;
          // 'OTA idle' / 'not started' : la session n'existe plus côté cible
          // (reboot, expiration). Dix essais n'y changeraient rien.
          if (!st.error && isOtaSessionGoneReply(st.reply)) {
            throw new Error(
              `OTA checkpoint failed (binary) at offset ${offset}: la cible n'a plus de session OTA `
              + `(${String(st.reply).trim()}) — relance l'OTA depuis le début.`
            );
          }
          if (attempt < checkpointMaxRetries) {
            appendLog(`Retry checkpoint status (binary) at offset ${offset} (${attempt}/${checkpointMaxRetries}): ${failure}`);
            updateLiveMetrics("binary_req", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);
            await sleep(OTA_STATUS_QUIET_MS + (150 * attempt));
          }
        }

        if (!checkpointOk) {
          const checkpointFailure = `OTA checkpoint failed (binary) at offset ${offset}: ${failure}`;
          throw checkpointBadReply ? new Error(checkpointFailure) : otaSilentTargetError(checkpointFailure);
        }
        checkpointSumMs += performance.now() - checkpointStartMs;
        checkpointCount += 1;
      }

      const pct = Math.floor((offset * 100) / fwSize);
      if (pct !== lastProgressPct && (pct % 2 === 0 || offset === fwSize)) {
        setProgress(pct);
        setOtaStatus(`Progress: ${pct}% (${chunkIndex}/${totalChunks})`);
        updateLiveMetrics(
          "binary_req",
          offset,
          fwSize,
          tStart,
          chunkWriteAttempts,
          chunkWriteFailures,
          chunkServerRejects
        );
        lastProgressPct = pct;
      }
    }

    // END se rejoue : sa réponse se perd comme n'importe quel paquet, et un
    // seul END sans réponse faisait échouer une OTA entièrement transférée.
    // Les cibles récentes répondent de nouveau « OK - OTA staged » à un END
    // répété. Les anciennes referment la session en validant l'image et
    // répondent « OTA not started » : comme la session était encore ouverte
    // juste avant, c'est que le premier END a abouti et que seule sa réponse
    // s'est perdue.
    let endOk = false;
    let endFailure = "";
    for (let attempt = 1; attempt <= OTA_END_ATTEMPTS && !otaCancelRequested; attempt += 1) {
      otaTargetCleanup.endAttempted = true;
      const endRes = await client.sendOtaBinaryCmd(
        targetFullKeyHex,
        OTA_BIN_OP.END,
        new Uint8Array(),
        true,
        12000,
        500
      );
      if (!endRes.error && isOkOtaReply(endRes.replyText)) {
        endOk = true;
        break;
      }
      if (!endRes.error && attempt > 1 && /not started/i.test(endRes.replyText || "")) {
        appendLog("END : réponse du premier END perdue, la cible a déjà refermé la session (image validée, cible ancienne).");
        endOk = true;
        break;
      }
      if (!endRes.error) {
        throw new Error(`OTA end failed (binary): ${endRes.replyText}`);
      }
      endFailure = endRes.error;
      if (attempt < OTA_END_ATTEMPTS) {
        appendLog(`END sans réponse (${attempt}/${OTA_END_ATTEMPTS}): ${endRes.error} — nouvel essai.`);
        await sleep(OTA_STATUS_QUIET_MS);
      }
    }
    if (!endOk) {
      // Annulation pendant END : la boucle s'arrête sans avoir rien nettoyé,
      // le catch envoie l'ABORT (session encore ouverte côté cible).
      if (otaCancelRequested) throw new Error("OTA annulée.");
      throw new Error(`OTA end failed (binary): ${endFailure}`);
    }
    shouldCleanupTargetOta = false;

    if (writeRttCount > 0) {
      appendLog(
        `Timing: write RTT moyen ${(writeRttSumMs / writeRttCount).toFixed(1)}ms `
        + `(max ${writeRttMaxMs.toFixed(0)}ms, ${writeRttCount} mesures) | `
        + `checkpoints ${checkpointCount} x ${checkpointCount > 0 ? (checkpointSumMs / checkpointCount).toFixed(0) : 0}ms `
        + `(total ${(checkpointSumMs / 1000).toFixed(1)}s) | `
        + `pacing ${(feedGapSleepMs / 1000).toFixed(1)}s (gap final ${dynamicGapMs}ms) | `
        + `backpressure code=3: ${otaBusyStats.events} attentes, ${(otaBusyStats.sleepMs / 1000).toFixed(1)}s | `
        + `NACK ciblé: ${repairedChunks} chunk(s)/${repairedBytes} octets`
        + `${repairSendFailures ? ` (${repairSendFailures} échec(s))` : ""} | `
        + `rejeu classique: ${classicReplayChunks} chunk(s)/${classicReplayBytes} octets, ${resyncEvents} resync`
      );
    }

    await sleep(1000);
    await sendTargetRebootRepeatedly(targetHex);

    const durationSec = (performance.now() - tStart) / 1000.0;
    const sendFailureRatePct = chunkWriteAttempts > 0
      ? (chunkWriteFailures * 100.0) / chunkWriteAttempts
      : 0;
    const serverRejectRatePct = chunkWriteAttempts > 0
      ? (chunkServerRejects * 100.0) / chunkWriteAttempts
      : 0;
    const totalRejects = chunkWriteFailures + chunkServerRejects;
    const failureRatePct = chunkWriteAttempts > 0
      ? (totalRejects * 100.0) / chunkWriteAttempts
      : 0;

    return {
      transport: "binary_req",
      fwSize,
      totalChunks,
      chunkSize,
      ackEvery,
      durationSec,
      chunkWriteAttempts,
      chunkWriteFailures,
      chunkServerRejects,
      totalRejects,
      sendFailureRatePct,
      serverRejectRatePct,
      failureRatePct,
    };
  } catch (e) {
    // shouldCleanupTargetOta est remis à false par les chemins qui ont déjà
    // nettoyé (annulation en tête de boucle) ou n'ont rien à nettoyer (END
    // abouti). Une exception levée avec l'annulation demandée — pendant END, un
    // checkpoint, une réparation — sautait ce nettoyage et laissait la session
    // ouverte sur la cible.
    if (shouldCleanupTargetOta) {
      if (otaCancelRequested) {
        await abortTargetOtaSession(targetHex, targetFullKeyHex, "annulation");
      } else if (e?.otaKeepSession) {
        noteOtaSessionLeftOpen();
      } else {
        await abortTargetOtaSession(targetHex, targetFullKeyHex, "binary failure");
      }
    }
    throw e;
  }
}

async function runTextOta(params) {
  const {
    targetHex,
    firmwareVariants,
    chunkSizeInput,
    ackEveryInput,
    noAckGapMs,
    checkpointTimeoutMs,
    statusTimeoutMs,
    ackSettleGapMs,
    radioProfile,
  } = params;
  let firmware = params.firmware;
  let firmwareMd5 = params.firmwareMd5;

  if (chunkSizeInput < 16 || chunkSizeInput > 80) {
    throw new Error("chunk_size doit être entre 16 et 80 en mode texte");
  }
  if (ackEveryInput < 1 || ackEveryInput > 64) {
    throw new Error("ack_every doit être entre 1 et 64");
  }
  if (!firmware || firmware.length === 0) {
    throw new Error("firmware vide");
  }
  if (!/^[0-9a-f]{32}$/i.test(String(firmwareMd5 || ""))) {
    throw new Error("md5 firmware invalide");
  }

  const targetPrefix = client.normalizeTargetPrefix(targetHex);
  let fwSize = firmware.length;
  let chunkSize = chunkSizeInput;
  let ackEvery = ackEveryInput;

  const computeSafeChunkLimit = () => {
    const limit = maxOtaChunkForOffset(Math.max(0, fwSize - 1));
    if (limit < 16) {
      throw new Error(`transport texte trop limité pour OTA (chunk max sécurisé ${limit})`);
    }
    if (chunkSize > limit) {
      appendLog(`Chunk size ajusté de ${chunkSize} à ${limit} (limite transport texte).`);
      chunkSize = limit;
    }
  };
  computeSafeChunkLimit();

  let totalChunks = estimateOtaChunkCount(fwSize, chunkSize);
  if (totalChunks <= 0) {
    throw new Error("impossible de calculer le plan de chunks");
  }

  // Voir runBinaryOta : la forme (gzip ou brute) est choisie après la sonde.
  const applyFirmwareVariant = (variant, why) => {
    if (!variant) return;
    if (firmware !== variant.bytes) {
      firmware = variant.bytes;
      firmwareMd5 = variant.md5;
      fwSize = firmware.length;
      computeSafeChunkLimit();
      totalChunks = estimateOtaChunkCount(fwSize, chunkSize);
    }
    appendLog(`Firmware retenu: ${variant.format} ${fwSize} bytes (md5=${firmwareMd5}) [${why}]`);
  };

  appendLog(`OTA target prefix: ${targetPrefix}`);
  appendLog(`Firmware: ${fwSize} bytes (md5=${firmwareMd5})`);
  appendLog(`Chunk size: ${chunkSize} bytes (${totalChunks} chunks)`);
  appendLog(`Ack every: ${ackEvery} chunk(s)`);
  if (radioProfile) {
    appendLog(
      `Radio profile: BW=${radioProfile.bwKhz.toFixed(1)}kHz SF=${radioProfile.sf} `
      + `CR=${radioProfile.cr} factor=${radioProfile.airFactor.toFixed(2)}`
    );
  }

  const statusTimeoutSec = clamp((Number(statusTimeoutMs) || 4000) / 1000.0, 2.0, 15.0);
  const startTimeoutSec = clamp(Math.max(8.0, statusTimeoutSec * 2.2), 8.0, 25.0);
  const beginTimeoutSec = clamp(Math.max(10.0, statusTimeoutSec * 2.8), 10.0, 30.0);
  const endTimeoutSec = clamp(Math.max(12.0, statusTimeoutSec * 3.0), 12.0, 35.0);
  const writeAckTimeoutSec = clamp(Math.max(5.0, (checkpointTimeoutMs / 1000.0) * 1.6), 5.0, 15.0);

  const tStart = performance.now();
  let offset = 0;
  let chunkIndex = 0;
  let chunksSinceAck = 0;
  let chunkWriteAttempts = 0;
  let chunkWriteFailures = 0;
  let chunkServerRejects = 0;
  let lastProgressPct = -1;
  let shouldCleanupTargetOta = false;
  let resuming = false;

  // Voir runBinaryOta : coupe court aux boucles de resynchronisation sans progrès.
  let lastResyncOffset = -1;
  let resyncStalls = 0;
  const noteResync = (newOffset) => {
    resyncStalls = newOffset <= lastResyncOffset ? resyncStalls + 1 : 0;
    lastResyncOffset = newOffset;
    appendLog(`Resync offset -> ${newOffset}/${fwSize}`);
    if (resyncStalls >= 5) {
      throw new Error(`OTA bloquée: resynchronisations répétées sans progression à l'offset ${newOffset}`);
    }
  };

  updateLiveMetrics("text_cmd", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);

  try {
    let startRes = await client.sendRepeaterCmdAndWaitReply(targetHex, "start ota", startTimeoutSec);
    if (startRes.error?.includes("timeout waiting reply")) {
      const waitedMs = Number(startRes.waitMs) || (startTimeoutSec * 1000);
      appendLog(
        `START texte sans réponse après ${(waitedMs / 1000).toFixed(1)}s `
        + `(route ${startRes.routeFlood ? "flood" : "directe"}) — nouvelle tentative…`
      );
      await sleep(1500);
      startRes = await client.sendRepeaterCmdAndWaitReply(targetHex, "start ota", startTimeoutSec);
    }
    if (startRes.error) {
      throw new Error(`Start OTA failed: ${startRes.error}`);
    }

    let startReply = String(startRes.reply || "");
    if (!isOkOtaReply(startReply)) {
      if (startReply.toLowerCase().includes("already running")) {
        const st = await getOtaStatus(targetHex, statusTimeoutSec);
        let resumeVariant = (st.status && st.status.done <= st.status.total)
          ? matchFirmwareVariantBySize(firmwareVariants, st.status.total)
          : null;
        if (!resumeVariant && st.status && st.status.total === fwSize && st.status.done <= fwSize) {
          resumeVariant = { bytes: firmware, md5: firmwareMd5, format: "forme courante" };
        }
        if (resumeVariant) {
          applyFirmwareVariant(resumeVariant, "reprise de session");
          offset = st.status.done;
          chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
          resuming = true;
          appendLog(`Reprise de session OTA à l'offset ${offset}/${fwSize}`);
        } else {
          appendLog(
            `Text OTA: session précédente incompatible, reset requis`
            + `${st.error ? ` (${st.error})` : st.reply ? ` (${st.reply})` : ""}.`
          );
          const resetOk = await abortTargetOtaSession(targetHex, "", "restart text");
          if (!resetOk) {
            throw new Error(
              `Start OTA failed: ${startReply}`
              + `${st.error ? `; ${st.error}` : st.reply ? `; status=${st.reply}` : ""}`
            );
          }
          startRes = await client.sendRepeaterCmdAndWaitReply(targetHex, "start ota", startTimeoutSec);
          if (startRes.error) {
            throw new Error(`Start OTA failed after abort: ${startRes.error}`);
          }
          startReply = String(startRes.reply || "");
          if (!isOkOtaReply(startReply)) {
            throw new Error(`Start OTA failed after abort: ${startReply}`);
          }
        }
      } else {
        throw new Error(`Start OTA failed: ${startReply}`);
      }
    }

    shouldCleanupTargetOta = true;

    let anyBoard = false;
    if (!resuming) {
      anyBoard = Boolean((await checkImageAgainstStartReply(startReply, firmwareVariants)).overridden);
      const chosen = chooseFirmwareVariant(startReply, firmwareVariants);
      if (chosen) {
        applyFirmwareVariant(chosen, targetSupportsGzip(startReply) ? "cible avec décompression" : "cible gz=0, bin brut");
      }
    }

    // En reprise, la session a déjà accepté son BEGIN : le renvoyer ferait
    // échouer l'OTA ("already running"), y compris à offset 0.
    if (!resuming) {
      let beginCmd = `ota begin ${fwSize} ${firmwareMd5} ${ackEvery}${anyBoard ? " anyboard" : ""}`;
      let beginRes = await client.sendRepeaterCmdAndWaitReply(targetHex, beginCmd, beginTimeoutSec);
      if (!beginRes.error && !isOkOtaReply(beginRes.reply) && ackEvery > 1) {
        const r = String(beginRes.reply || "").toLowerCase();
        if (r.includes("too many args") || r.includes("bad ack")) {
          appendLog("Target ne supporte pas ack_every sur begin, fallback à ack_every=1.");
          ackEvery = 1;
          beginCmd = `ota begin ${fwSize} ${firmwareMd5}`;
          beginRes = await client.sendRepeaterCmdAndWaitReply(targetHex, beginCmd, beginTimeoutSec);
        }
      }
      if (beginRes.error) {
        throw new Error(`OTA begin failed: ${beginRes.error}`);
      }
      if (!isOkOtaReply(beginRes.reply)) {
        throw new Error(`OTA begin failed: ${beginRes.reply}`);
      }
    }

    while (offset < fwSize) {
      if (otaCancelRequested) {
        // Abort confirmé : un "ota abort" perdu laisserait la session cible armée.
        await abortTargetOtaSession(targetHex, "", "annulation");
        shouldCleanupTargetOta = false;
        throw new Error("OTA annulée.");
      }

      const pendingOffsetErr = client.popLatestOffsetError(targetPrefix);
      if (pendingOffsetErr && pendingOffsetErr.expected !== offset && pendingOffsetErr.expected <= fwSize) {
        chunkWriteFailures += 1;
        chunkServerRejects += estimateRejectedChunks(offset, pendingOffsetErr.expected, chunkSize);
        offset = pendingOffsetErr.expected;
        chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
        chunksSinceAck = 0;
        noteResync(offset);
        continue;
      }

      const maxChunk = maxOtaChunkForOffset(offset);
      if (maxChunk < 1) {
        throw new Error(`OTA write failed at offset ${offset}: no room left for ota write command`);
      }

      const chunkLen = Math.min(chunkSize, maxChunk, fwSize - offset);
      const chunk = firmware.subarray(offset, offset + chunkLen);
      const chunkCmd = `ota write ${offset} ${bytesToHex(chunk)}`;
      const isLastChunk = offset + chunkLen >= fwSize;
      const checkpointDue = (chunksSinceAck + 1 >= ackEvery) || isLastChunk;

      if (!checkpointDue) {
        chunkWriteAttempts += 1;
        let sendErr = await client.sendRepeaterCmdNoReply(targetHex, chunkCmd);
        // code=3 : file TX du companion pleine — backpressure locale, on
        // laisse drainer (~48 ms/paquet) et on resoumet le même chunk, borné
        // par une échéance murale. Voir le même traitement en binaire.
        if (isCompanionTableFull(sendErr)) {
          const busyDeadlineMs = performance.now() + Math.max(8000, (Number(checkpointTimeoutMs) || 1500) * 4);
          let busyWaits = 0;
          while (isCompanionTableFull(sendErr)
                 && performance.now() < busyDeadlineMs && !otaCancelRequested) {
            busyWaits += 1;
            const busySleep = otaBusyRetryDelay(noAckGapMs, busyWaits);
            otaBusyStats.events += 1;
            otaBusyStats.sleepMs += busySleep;
            await sleep(busySleep);
            // Pas de chunkWriteAttempts ici : un refus « file pleine » n'est
            // pas une tentative d'écriture.
            sendErr = await client.sendRepeaterCmdNoReply(targetHex, chunkCmd);
          }
        }
        if (sendErr) {
          chunkWriteFailures += 1;
          updateLiveMetrics("text_cmd", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);
          const st = await getOtaStatus(targetHex, statusTimeoutSec);
          if (st.status && st.status.done !== offset) {
            chunkServerRejects += estimateRejectedChunks(offset, st.status.done, chunkSize);
            offset = st.status.done;
            chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
            chunksSinceAck = 0;
            noteResync(offset);
            continue;
          }
          const failure = st.error ? sendErr : `${sendErr}; status=${st.reply}`;
          const writeFailure = `OTA write failed at offset ${offset}: ${failure}`;
          throw st.error ? otaSilentTargetError(writeFailure) : new Error(writeFailure);
        }
        offset += chunkLen;
        chunkIndex += 1;
        chunksSinceAck += 1;

        const postSendErr = client.popLatestOffsetError(targetPrefix);
        if (postSendErr && postSendErr.expected !== offset && postSendErr.expected <= fwSize) {
          chunkWriteFailures += 1;
          chunkServerRejects += estimateRejectedChunks(offset, postSendErr.expected, chunkSize);
          offset = postSendErr.expected;
          chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
          chunksSinceAck = 0;
          noteResync(offset);
          continue;
        }
        if (noAckGapMs > 0) await sleep(noAckGapMs);
      } else {
        let chunkSent = false;
        let failure = "checkpoint ack missing";
        const checkpointMaxRetries = 10;
        // Voir runBinaryOta : une cible seulement muette garde sa session.
        let checkpointBadReply = false;
        for (let attempt = 1; attempt <= checkpointMaxRetries; attempt += 1) {
          if (otaCancelRequested) throw new Error("OTA annulée.");
          chunkWriteAttempts += 1;
          const timeoutSec = (ackEvery > 1 ? checkpointTimeoutMs / 1000.0 : writeAckTimeoutSec);
          const writeRes = await client.sendRepeaterCmdAndWaitReply(targetHex, chunkCmd, timeoutSec);
          const reply = String(writeRes.reply || "");
          const okReply = reply === "" || isOkOtaReply(reply);

          if (!writeRes.error && okReply) {
            offset += chunkLen;
            chunkIndex += 1;
            chunksSinceAck = 0;
            chunkSent = true;
            break;
          }

          chunkWriteFailures += 1;

          if (writeRes.error && ackEvery > 1 && writeRes.error.startsWith("timeout waiting reply")) {
            offset += chunkLen;
            chunkIndex += 1;
            chunksSinceAck = 0;
            chunkSent = true;
            break;
          }

          const offErr = !writeRes.error ? parseOtaOffsetError(reply) : null;
          if (offErr) {
            if (offErr.expected < offset + chunkLen) {
              chunkServerRejects += estimateRejectedChunks(offset + chunkLen, offErr.expected, chunkSize);
            }
            if (offErr.expected >= offset + chunkLen) {
              offset = offErr.expected;
              chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
              chunksSinceAck = 0;
              chunkSent = true;
              break;
            }
            if (offErr.expected < offset) {
              offset = offErr.expected;
              chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
              chunksSinceAck = 0;
              chunkSent = true;
              noteResync(offset);
              break;
            }
          }

          failure = writeRes.error || reply || failure;
          if (!writeRes.error) checkpointBadReply = true;
          if (!writeRes.error && !offErr && isOtaSessionGoneReply(reply)) {
            throw new Error(
              `OTA write failed at offset ${offset}: la cible n'a plus de session OTA `
              + `(${reply.trim()}) — relance l'OTA depuis le début.`
            );
          }
          if (attempt < checkpointMaxRetries) {
            appendLog(`Retry checkpoint at offset ${offset} (${attempt}/${checkpointMaxRetries})`);
            updateLiveMetrics("text_cmd", offset, fwSize, tStart, chunkWriteAttempts, chunkWriteFailures, chunkServerRejects);
            await sleep(120 * attempt);
            continue;
          }

          const st = await getOtaStatus(targetHex, statusTimeoutSec);
          if (st.status && st.status.total === fwSize && st.status.done <= fwSize) {
            if (st.status.done >= offset + chunkLen) {
              offset = st.status.done;
              chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
              chunksSinceAck = 0;
              chunkSent = true;
              break;
            }
            if (st.status.done < offset) {
              chunkServerRejects += estimateRejectedChunks(offset, st.status.done, chunkSize);
              offset = st.status.done;
              chunkIndex = estimateOtaChunkIndex(offset, chunkSize);
              chunksSinceAck = 0;
              chunkSent = true;
              noteResync(offset);
              break;
            }
          }
          if (!st.error && st.reply) {
            failure = `${failure}; status=${st.reply}`;
            checkpointBadReply = true;
          }
        }
        if (!chunkSent) {
          const checkpointFailure = `OTA write failed at offset ${offset}: ${failure}`;
          throw checkpointBadReply ? new Error(checkpointFailure) : otaSilentTargetError(checkpointFailure);
        }
        if (ackSettleGapMs > 0) await sleep(ackSettleGapMs);
      }

      const pct = Math.floor((offset * 100) / fwSize);
      if (pct !== lastProgressPct && (pct % 2 === 0 || offset === fwSize)) {
        setProgress(pct);
        setOtaStatus(`Progress: ${pct}% (${chunkIndex}/${totalChunks})`);
        updateLiveMetrics(
          "text_cmd",
          offset,
          fwSize,
          tStart,
          chunkWriteAttempts,
          chunkWriteFailures,
          chunkServerRejects
        );
        lastProgressPct = pct;
      }
    }

    // END se rejoue comme en binaire (voir runBinaryOta) : une seule réponse
    // perdue faisait échouer une OTA entièrement transférée.
    let endOk = false;
    let endFailure = "";
    for (let attempt = 1; attempt <= OTA_END_ATTEMPTS && !otaCancelRequested; attempt += 1) {
      otaTargetCleanup.endAttempted = true;
      const endRes = await client.sendRepeaterCmdAndWaitReply(targetHex, "ota end", endTimeoutSec);
      if (!endRes.error && isOkOtaReply(endRes.reply)) {
        endOk = true;
        break;
      }
      if (!endRes.error && attempt > 1 && /not started/i.test(endRes.reply || "")) {
        appendLog("END : réponse du premier END perdue, la cible a déjà refermé la session (image validée, cible ancienne).");
        endOk = true;
        break;
      }
      if (!endRes.error) {
        throw new Error(`OTA end failed: ${endRes.reply}`);
      }
      endFailure = endRes.error;
      if (attempt < OTA_END_ATTEMPTS) {
        appendLog(`END sans réponse (${attempt}/${OTA_END_ATTEMPTS}): ${endRes.error} — nouvel essai.`);
        await sleep(OTA_STATUS_QUIET_MS);
      }
    }
    if (!endOk) {
      if (otaCancelRequested) throw new Error("OTA annulée.");
      throw new Error(`OTA end failed: ${endFailure}`);
    }
    shouldCleanupTargetOta = false;

    await sleep(1000);
    await sendTargetRebootRepeatedly(targetHex);

    const durationSec = (performance.now() - tStart) / 1000.0;
    const sendFailureRatePct = chunkWriteAttempts > 0
      ? (chunkWriteFailures * 100.0) / chunkWriteAttempts
      : 0;
    const serverRejectRatePct = chunkWriteAttempts > 0
      ? (chunkServerRejects * 100.0) / chunkWriteAttempts
      : 0;
    const totalRejects = chunkWriteFailures + chunkServerRejects;
    const failureRatePct = chunkWriteAttempts > 0
      ? (totalRejects * 100.0) / chunkWriteAttempts
      : 0;

    return {
      transport: "text_cmd",
      fwSize,
      totalChunks,
      chunkSize,
      ackEvery,
      durationSec,
      chunkWriteAttempts,
      chunkWriteFailures,
      chunkServerRejects,
      totalRejects,
      sendFailureRatePct,
      serverRejectRatePct,
      failureRatePct,
    };
  } catch (e) {
    // Voir runBinaryOta : annulation hors tête de boucle, et cible muette.
    if (shouldCleanupTargetOta) {
      if (otaCancelRequested) {
        await abortTargetOtaSession(targetHex, "", "annulation");
      } else if (e?.otaKeepSession) {
        noteOtaSessionLeftOpen();
      } else {
        await abortTargetOtaSession(targetHex, "", "text failure");
      }
    }
    throw e;
  }
}

async function runOtaWithAutoTransport(params) {
  const targetFullKeyHex = await client.resolveTargetFullKeyForBinary(params.targetHex);
  if (targetFullKeyHex) {
    appendLog(`Binary candidate: ${targetFullKeyHex.slice(0, 12)}...`);
    const binaryRes = await runBinaryOta({
      ...params,
      targetFullKeyHex,
    });
    if (binaryRes !== null) {
      return binaryRes;
    }
    appendLog("Fallback OTA transport: text commands");
  } else {
    appendLog("Binary OTA non possible (clé complète non résolue), fallback texte.");
  }

  const textParams = { ...params };
  if (textParams.radioProfile && Number.isFinite(Number(textParams.radioProfile.chunkText))) {
    const profChunk = clamp(Number(textParams.radioProfile.chunkText), 16, 80);
    if (textParams.chunkSizeInput !== profChunk) {
      appendLog(`Fallback chunk size adjusted to ${profChunk} (radio profile text mode)`);
    }
    textParams.chunkSizeInput = profChunk;
  } else if (textParams.chunkSizeInput > 80) {
    appendLog("Fallback chunk size adjusted to 80 (text mode limit)");
    textParams.chunkSizeInput = 80;
  }
  return runTextOta(textParams);
}

function formatUsbDeviceLabel(device) {
  if (!device) return "USB";
  const vid = Number(device.vendorId || 0).toString(16).padStart(4, "0");
  const pid = Number(device.productId || 0).toString(16).padStart(4, "0");
  return `USB ${vid}:${pid}`;
}

function updateSelfInfoUi(selfInfo, logRadio = false) {
  if (selfInfo) {
    lastSelfInfo = selfInfo;
    ui.selfName.textContent = `Nœud: ${selfInfo.name || "-"}`;
    const pub = selfInfo.public_key || "";
    ui.selfKey.textContent = `PubKey: ${pub ? pub.slice(0, 12) : "-"}`;
    if (ui.selfRadio) {
      ui.selfRadio.textContent = `Radio: ${formatRadioPresetText({
        freq: selfInfo.radio_freq,
        bw: selfInfo.radio_bw,
        sf: selfInfo.radio_sf,
        cr: selfInfo.radio_cr,
      })}`;
    }
    if (
      logRadio
      && Number.isFinite(Number(selfInfo.radio_bw))
      && Number.isFinite(Number(selfInfo.radio_sf))
      && Number.isFinite(Number(selfInfo.radio_cr))
    ) {
      appendLog(
        `Preset radio: ${Number(selfInfo.radio_freq).toFixed(3)} MHz, `
        + `BW ${Number(selfInfo.radio_bw).toFixed(1)} kHz, `
        + `SF${Number(selfInfo.radio_sf)}, CR${Number(selfInfo.radio_cr)}`
      );
    }
    return;
  }
  lastSelfInfo = null;
  ui.selfName.textContent = "Nœud: inconnu";
  ui.selfKey.textContent = "PubKey: -";
  if (ui.selfRadio) ui.selfRadio.textContent = "Radio: -";
}

async function syncSelfInfoFromNode(logErrors = false) {
  let selfInfo = null;
  const appStartTimeoutMs = client?.transport === "web_ble" ? 12000 : 5000;
  const deviceQueryTimeoutMs = client?.transport === "web_ble" ? 10000 : 5000;

  if (client?.transport !== "web_ble") {
    try {
      await client.sendDeviceQuery(deviceQueryTimeoutMs);
    } catch (e) {
      if (logErrors) appendLog(`DEVICE_QUERY timeout: ${e.message}`);
    }
  }

  if (client?.transport === "web_ble") {
    await sleep(250);
  }

  try {
    const startEvt = await client.sendAppStart(appStartTimeoutMs);
    if (startEvt?.type === "self_info") {
      selfInfo = startEvt.payload;
    } else if (startEvt?.type === "error") {
      if (logErrors) appendLog(`APP_START error code=${startEvt.payload?.error_code}`);
    }
  } catch (e) {
    if (client?.transport === "web_ble") {
      if (logErrors) appendLog(`APP_START timeout: ${e.message} (retry)`);
      await sleep(400);
      try {
        const retryEvt = await client.sendAppStart(appStartTimeoutMs);
        if (retryEvt?.type === "self_info") {
          selfInfo = retryEvt.payload;
        } else if (retryEvt?.type === "error" && logErrors) {
          appendLog(`APP_START retry error code=${retryEvt.payload?.error_code}`);
        }
      } catch (retryErr) {
        if (logErrors) appendLog(`APP_START retry timeout: ${retryErr.message}`);
      }
    } else if (logErrors) {
      appendLog(`APP_START timeout: ${e.message}`);
    }
  }
  updateSelfInfoUi(selfInfo, false);
  return selfInfo;
}

async function refreshKnownRepeaters(logToConsole = false) {
  if (!client || !client.connected) {
    resetTargetRepeaterSelect();
    return {};
  }
  try {
    const contacts = await client.requestContacts();
    updateTargetRepeaterSelect(contacts, true);
    const repeaters = Object.values(contacts || {}).filter((c) => isRepeaterContact(c)).length;
    updateTargetPathLine();
    if (logToConsole) {
      appendLog(`Répéteurs connus: ${repeaters}`);
    }
    return contacts;
  } catch (e) {
    resetTargetRepeaterSelect();
    if (logToConsole) appendLog(`Lecture contacts échouée: ${e.message}`);
    return {};
  }
}

// ---------------------------------------------------------------------------
// Chemin direct (zero saut) vers la cible
// ---------------------------------------------------------------------------
// La route d'un paquet n'est PAS choisie a l'envoi : BaseChatMesh lit le
// out_path memorise pour le contact et, des qu'il en existe un, emet en DIRECT
// le long de ce chemin (sendMessage, sendCommandData, sendLogin, sendBinaryReq :
// tous identiques sur ce point). Un chemin multi-saut herite d'une decouverte
// anterieure part donc vers le PREMIER RELAIS, pas vers la cible.
//
// Pour une OTA c'est redhibitoire :
//   - sur preset temporaire, les relais restent sur le preset standard : ils
//     n'entendent rien, la cible non plus, et tout le transfert tombe a l'eau ;
//   - meme sur le preset standard, chaque saut ajoute latence, airtime et
//     pertes, multiplies par des milliers de chunks.
//
// On impose donc out_path_len = 0 (direct, zero saut) AVANT toute commande vers
// la cible - login compris, puisque le login emprunte exactement la meme route.
// Le chemin d'origine est memorise pour restauration en fin d'OTA.
//
// Limite connue, a garder en tete : ceci ne maitrise que le sens
// companion -> cible. Le repeteur repond le long de SON propre out_path pour ce
// client, qu'aucune commande companion ne peut reecrire a distance ; il ne le
// reinitialise que sur un login recu en flood (MyMesh.cpp, "if (is_flood)").
// D'ou la sonde de verification : constater une reponse est le seul moyen de
// savoir que les DEUX sens fonctionnent en direct.
let forcedDirectPath = null; // { fullKey, contact, prevLen, prevPath, applied }
// Chemin d'origine photographié avant toute étape qui le réécrit (login rattrapé
// en flood, amorçage) : sans lui, la restauration finale remettait le chemin
// réappris en cours de route, jamais celui de l'utilisateur.
let originalPathSnapshot = null; // { fullKey, prevLen, prevPath }

// Remet le chemin photographié quand aucun forçage ne l'a pris en charge :
// forçage désactivé (l'amorçage a quand même purgé le chemin), ou échec avant
// l'étape de forçage.
// Renvoie true si le chemin est dans son état final (restauré, ou rien à
// faire), false si la restauration reste à faire (lien perdu, refus).
async function restoreUnusedPathSnapshot() {
  const snap = originalPathSnapshot;
  originalPathSnapshot = null;
  if (!snap) return true;
  if (!client?.connected) return false;
  const contact = await fetchContactRecord(snap.fullKey, true);
  if (!contact || Number(contact.out_path_len) === snap.prevLen) return true;
  const res = await client.setContactOutPath(contact, snap.prevLen, snap.prevPath);
  appendLog(res.ok
    ? `Chemin d'origine restauré vers ${targetKeyPreview(snap.fullKey)}.`
    : `Warning: restauration du chemin d'origine echouee (${res.error}).`);
  updateTargetPathLine();
  return Boolean(res.ok);
}

async function snapshotOriginalTargetPath(fullKeyHex) {
  const contact = await fetchContactRecord(fullKeyHex, true);
  originalPathSnapshot = contact
    ? {
      fullKey: normalizeHex(contact.public_key).slice(0, 64),
      prevLen: Number(contact.out_path_len),
      prevPath: hexToBytes(contact.out_path || ""),
    }
    : null;
  return originalPathSnapshot;
}

function contactIsDirectPath(contact) {
  const len = Number(contact?.out_path_len);
  return Number.isInteger(len) && len !== OUT_PATH_UNKNOWN && pathHopCount(len) === 0;
}

function describeContactPath(contact) {
  const len = Number(contact?.out_path_len);
  if (!Number.isInteger(len) || len === OUT_PATH_UNKNOWN) {
    return "inconnu (le prochain envoi partira en flood)";
  }
  if (!isValidPathLen(len)) return `encodage invalide (out_path_len=0x${len.toString(16)})`;
  const hops = pathHopCount(len);
  const size = pathHashSize(len);
  if (hops === 0) return `direct, 0 saut${size > 1 ? ` (hash ${size} o)` : ""}`;
  const raw = String(contact?.out_path || "");
  // 63 sauts x 3 octets = 378 caracteres hexa : illisible tel quel.
  const shown = raw.length > 24 ? `${raw.slice(0, 24)}…` : raw;
  return `${hops} saut${hops > 1 ? "s" : ""}${shown ? ` [${shown}]` : ""}`;
}

function lookupCachedContact(targetHex) {
  const clean = normalizeHex(targetHex || "");
  if (clean.length < 12) return null;
  const map = client?.contactsByKey || {};
  if (clean.length >= 64 && map[clean.slice(0, 64)]) return map[clean.slice(0, 64)];
  const prefix = clean.slice(0, 12);
  const keys = Object.keys(map).filter((k) => k.startsWith(prefix));
  return keys.length === 1 ? map[keys[0]] : null;
}

function updateTargetPathLine() {
  if (!ui.pathLine) return;
  const targetHex = getSelectedTargetHex();
  if (!client?.connected || targetHex.length < 12) {
    ui.pathLine.textContent = "Chemin vers la cible : -";
    ui.pathLine.className = "path-line";
    return;
  }
  const contact = lookupCachedContact(targetHex);
  if (!contact) {
    ui.pathLine.textContent = "Chemin vers la cible : contact inconnu du companion";
    ui.pathLine.className = "path-line warn";
    return;
  }
  const direct = contactIsDirectPath(contact);
  ui.pathLine.textContent = `Chemin vers la cible : ${describeContactPath(contact)}`;
  ui.pathLine.className = `path-line ${direct ? "ok" : "warn"}`;
}

async function fetchContactRecord(fullKeyHex, refresh = false) {
  const full = normalizeHex(fullKeyHex || "").slice(0, 64);
  if (full.length < 64) return null;
  if (!refresh && client?.contactsByKey?.[full]) return client.contactsByKey[full];
  try {
    await client.requestContacts();
  } catch (e) {
    appendLog(`Lecture contacts echouee (${e.message}) : chemin memorise inconnu.`);
  }
  return client?.contactsByKey?.[full] || null;
}

// Impose le chemin direct et memorise l'ancien pour la restauration.
async function forceDirectPathToTarget(fullKeyHex, reason = "ota") {
  const contact = await fetchContactRecord(fullKeyHex, true);
  if (!contact) {
    throw new Error(
      "Contact introuvable dans le companion : impossible d'imposer un chemin direct. "
      + "Attends un advert de la cible (ou importe-la dans l'app companion), puis rafraichis la liste."
    );
  }

  const contactKey = normalizeHex(contact.public_key).slice(0, 64);
  const snap = originalPathSnapshot?.fullKey === contactKey ? originalPathSnapshot : null;
  originalPathSnapshot = null;
  const prevLen = snap ? snap.prevLen : Number(contact.out_path_len);
  const prevPath = snap ? snap.prevPath : hexToBytes(contact.out_path || "");
  // Zero saut en conservant la taille de hash du noeud : ecrire un 0 brut
  // forcerait le contact en mode hash 1 octet.
  const directLen = directPathLenFrom(Number(contact.out_path_len));
  forcedDirectPath = {
    fullKey: contactKey,
    contact: { ...contact },
    prevLen,
    prevPath,
    directLen,
    applied: false,
  };

  appendLog(`Chemin memorise vers ${targetKeyPreview(fullKeyHex)} : ${describeContactPath(contact)}.`);

  if (contactIsDirectPath(contact)) {
    forcedDirectPath.applied = true;
    appendLog("Chemin deja direct (0 saut) : rien a reecrire.");
    updateTargetPathLine();
    return forcedDirectPath;
  }

  const res = await client.setContactOutPath(forcedDirectPath.contact, directLen, new Uint8Array());
  if (!res.ok) {
    forcedDirectPath = null;
    throw new Error(
      `Forcage du chemin direct refuse par le companion (${res.error}). `
      + "Sans chemin direct, les paquets OTA partiraient vers un relais."
    );
  }
  forcedDirectPath.applied = true;
  forcedDirectPath.contact.out_path_len = directLen;
  forcedDirectPath.contact.out_path = "";
  appendLog(
    `Chemin force en direct 0 saut (${reason}) : commandes et chunks partiront `
    + "vers la cible sans relais."
  );
  updateTargetPathLine();
  return forcedDirectPath;
}

// Re-impose le chemin direct sans relire les contacts (une trame USB, idempotent).
// Necessaire apres chaque phase susceptible d'avoir fait REAPPRENDRE un chemin au
// companion : toute reponse recue en flood passe par BaseChatMesh::onPeerPathRecv,
// qui reecrit out_path avec la route du paquet.
async function reassertDirectPath(reason) {
  if (!forcedDirectPath?.applied || !client?.connected) return;
  const res = await client.setContactOutPath(
    forcedDirectPath.contact,
    forcedDirectPath.directLen ?? 0,
    new Uint8Array()
  );
  if (!res.ok) {
    appendLog(`Warning: re-application du chemin direct echouee (${reason} : ${res.error}).`);
    return;
  }
  updateTargetPathLine();
}

// Relit le chemin reellement memorise apres un evenement qui a pu le faire
// changer (login rattrape en flood, par exemple) et le commente.
async function reportLearnedPath(reason) {
  if (!forcedDirectPath) return null;
  const contact = await fetchContactRecord(forcedDirectPath.fullKey, true);
  if (!contact) return null;
  appendLog(`Chemin appris apres ${reason} : ${describeContactPath(contact)}.`);
  if (!contactIsDirectPath(contact) && Number(contact.out_path_len) !== OUT_PATH_UNKNOWN) {
    appendLog(
      "ATTENTION: la cible n'a repondu qu'en multi-saut. Une OTA sur preset radio "
      + "temporaire ne peut PAS aboutir ainsi (les relais restent sur le preset "
      + "standard). Rapproche-toi de la cible, ou desactive le preset temporaire."
    );
    await reassertDirectPath(reason);
  }
  updateTargetPathLine();
  return contact;
}

// Amorce le chemin RETOUR (repeteur -> companion), que le forcage du contact ne
// touche pas : le repeteur repond le long de SON propre out_path pour ce client,
// et aucune commande companion ne peut le reecrire a distance.
//
// Le firmware offre quand meme une prise, et une seule : sur une requete recue
// en FLOOD, simple_repeater repond par un PATH return (`if (packet->isRouteFlood())`
// dans onPeerDataRecv), AVANT meme de consulter son out_path memorise. La reponse
// revient donc meme si sa route stockee est perimee. Le companion, en recevant ce
// PATH return, memorise la route et renvoie AUTOMATIQUEMENT un chemin reciproque
// en direct (Mesh.cpp: "send a reciprocal return path to sender") ; le repeteur le
// range dans client->out_path. Les deux sens sont alors alignes sur la route
// reellement empruntee par le flood.
//
// D'ou la sequence : purger le chemin memorise (pour que l'envoi reparte en
// flood) puis emettre UNE requete binaire inoffensive, ici OTA STATUS.
//
// Pourquoi pas une commande CLI texte : sur TXT_MSG, l'ACK comme la reponse
// passent par client->out_path des qu'il est connu (flood ou pas), donc une route
// retour perimee reste perimee. Seules les requetes binaires - et un login recu en
// flood, qui remet en plus out_path a UNKNOWN - font le travail.
//
// Appele deux fois : sur le preset standard (ou un flood peut encore passer par un
// relais, d'ou la verification du nombre de sauts), puis sur le preset temporaire
// ou un flood est forcement direct, aucun relais n'y ecoutant.
async function primeReturnPath(targetHex, fullKeyHex, reason) {
  const full = normalizeHex(fullKeyHex || "").slice(0, 64);
  if (full.length < 64) {
    appendLog(
      `Chemin retour (${reason}) : cle complete de la cible inconnue, amorcage impossible. `
      + "Si la cible reste muette, son chemin de retour est peut-etre perime."
    );
    return { ok: false, error: "cle complete non resolue" };
  }

  appendLog(`Chemin retour (${reason}) : purge du chemin puis requete en flood…`);
  const reset = await client.resetPath(full);
  if (!reset.ok) {
    appendLog(`Chemin retour (${reason}) : purge refusee (${reset.error}), requete envoyee telle quelle.`);
  }

  const res = await getOtaStatusBinary(full, 2, 8000);
  if (res.error) {
    appendLog(
      `Chemin retour (${reason}) : pas de reponse (${res.error}). Le chemin de retour du `
      + "repeteur n'a pas pu etre reamorce."
    );
    return { ok: false, error: res.error };
  }

  // La reponse est arrivee : le PATH return a ete traite des deux cotes.
  const contact = await fetchContactRecord(full, true);
  const hops = contact ? pathHopCount(contact.out_path_len) : -1;
  if (contact && Number(contact.out_path_len) === OUT_PATH_UNKNOWN) {
    appendLog(
      `Chemin retour (${reason}) : cible joignable, mais aucune route memorisee `
      + "(reponse recue hors PATH return) — le sens retour reste incertain."
    );
  } else if (hops === 0) {
    appendLog(`Chemin retour (${reason}) : aligne en direct 0 saut dans les deux sens.`);
  } else if (hops > 0) {
    appendLog(
      `Chemin retour (${reason}) : le flood est passe par ${hops} relais — la cible n'est `
      + "donc PAS joignable en direct depuis ce companion. Une OTA sur preset temporaire "
      + "ne peut pas aboutir ; rapproche-toi, ou desactive le preset temporaire."
    );
  }
  updateTargetPathLine();
  return { ok: true, via: "binaire", reply: res.reply, hops };
}

// Même convention que restoreUnusedPathSnapshot : true = état final atteint
// (restauré, rien à restaurer, ou conservé à la demande), false = reste à faire.
async function restoreTargetContactPath() {
  const state = forcedDirectPath;
  forcedDirectPath = null;
  if (!state?.applied || state.prevLen === state.directLen) {
    updateTargetPathLine();
    return true;
  }
  if (!ui.restorePathAfter?.checked) {
    appendLog("Chemin direct conserve pour la cible (restauration desactivee).");
    updateTargetPathLine();
    return true;
  }
  if (!client?.connected) return false;
  const res = await client.setContactOutPath(state.contact, state.prevLen, state.prevPath);
  if (res.ok) {
    appendLog(
      `Chemin d'origine restaure vers ${targetKeyPreview(state.fullKey)} (`
      + `${state.prevLen === OUT_PATH_UNKNOWN ? "inconnu/flood" : `${pathHopCount(state.prevLen)} saut(s)`}).`
    );
  } else {
    appendLog(`Warning: restauration du chemin d'origine echouee (${res.error}).`);
  }
  updateTargetPathLine();
  return Boolean(res.ok);
}

// BaseChatMesh::sendLogin() emet en DIRECT des qu'un out_path est memorise pour
// le contact, sans aucun repli en flood. Sur un chemin perime - cible rebootee,
// reflashee, voisin disparu - le paquet part dans le vide et la cible ne repond
// rien : exactement le meme silence qu'un mot de passe refuse ou qu'un rejeu.
// Les apps companion s'en sortent en purgeant le chemin puis en refloodant ; on
// fait pareil au lieu d'abandonner sur le premier timeout.
async function loginWithPathRecovery(fullKeyHex, password) {
  let res = await client.sendLogin(fullKeyHex, password);
  if (res.ok || !String(res.error || "").includes("timeout")) return res;

  appendLog(
    "Login sans reponse : purge du chemin direct memorise vers la cible, "
    + "puis nouvelle tentative (qui repartira en flood)."
  );
  const reset = await client.resetPath(fullKeyHex);
  if (!reset.ok) {
    appendLog(`Purge du chemin impossible (${reset.error}) - nouvelle tentative sur le meme chemin.`);
  }
  await sleep(500);

  res = await client.sendLogin(fullKeyHex, password);
  if (res.ok) {
    appendLog("Login abouti apres purge : la route directe memorisee etait perimee.");
    // La purge a fait repartir le login en flood : bonne nouvelle pour le sens
    // retour (handleLoginReq remet client->out_path_len a UNKNOWN sur un login
    // recu en flood), mais le companion a pu REAPPRENDRE un chemin multi-saut
    // au passage. On relit ce qu'il a retenu et on re-impose direct au besoin.
    await reportLearnedPath("login flood");
  }
  return res;
}

// Tolerance avant de considerer la RTC du noeud comme desynchronisee.
const NODE_CLOCK_MAX_DRIFT_SECS = 5;

// Le noeud client horodate lui-meme le login et les requetes binaires avec sa
// RTC, et un repeteur refuse EN SILENCE tout horodatage <= au dernier vu pour ce
// client : handleLoginReq() renvoie 0 (aucune reponse emise) et onPeerDataRecv()
// classe la commande en "possible replay attack". Une RTC client en retard
// (reflash, coupure d'alim, horloge jamais reglee) rend donc la cible totalement
// muette pour cette page, login compris, alors qu'une autre app - qui remet
// l'horloge a l'heure en se connectant - continue de passer. On lit l'horloge du
// noeud, on l'avance si besoin (le firmware refuse tout recul) et on garde
// l'ecart pour horodater les commandes CLI comme le noeud le ferait.
async function syncNodeClock() {
  const browserNow = Math.floor(Date.now() / 1000);
  const nodeNow = await client.getDeviceTime();
  if (!nodeNow) {
    client.nodeClockOffsetSecs = 0;
    client.lastCliTimestamp = 0;
    appendLog("Horloge noeud: lecture non supportee, horodatage CLI sur l'heure du PC.");
    return;
  }

  const driftSecs = nodeNow - browserNow;
  client.nodeClockOffsetSecs = driftSecs;
  client.lastCliTimestamp = 0;
  appendLog(
    `Horloge noeud: ${formatEpochUtc(nodeNow)} UTC (PC: ${formatEpochUtc(browserNow)} UTC, `
    + `ecart ${driftSecs >= 0 ? "+" : ""}${driftSecs}s)`
  );

  if (driftSecs <= -NODE_CLOCK_MAX_DRIFT_SECS) {
    const res = await client.setDeviceTime(browserNow);
    if (res.ok) {
      client.nodeClockOffsetSecs = 0;
      appendLog(`Horloge noeud resynchronisee sur le PC (+${-driftSecs}s) : anti-rejeu des cibles evite.`);
    } else {
      appendLog(
        `Horloge noeud NON resynchronisee (${res.error}) alors qu'elle a ${-driftSecs}s de retard. `
        + "Si la cible ne repond ni au login ni aux commandes, c'est la cause la plus probable "
        + "(protection anti-rejeu) : remets l'heure du noeud a jour avec l'app companion."
      );
    }
  } else if (driftSecs >= NODE_CLOCK_MAX_DRIFT_SECS) {
    appendLog(
      `Horloge noeud en avance de ${driftSecs}s sur le PC : les commandes CLI sont horodatees `
      + "sur l'heure du noeud (l'heure du PC serait vue comme un rejeu par la cible)."
    );
  }
}

async function initClientSession(baudrate) {
  const selfInfo = await syncSelfInfoFromNode(true);

  await syncNodeClock();

  try {
    await recoverPendingCompanionRestore(selfInfo);
  } catch (e) {
    appendLog(`Restauration après OTA interrompue impossible: ${e.message}`);
  }

  await refreshKnownRepeaters(true);

  updateSelfInfoUi(selfInfo, true);
  if (ui.autoTune?.checked) recalcAutoFromCurrentSelection("connect");

  const mode = getTransportLabel(client.transport);
  const usesBaud = client.transport !== "web_ble" && client.transport !== "web_tcp";
  const speedSuffix = usesBaud ? ` (${baudrate} bps)` : "";
  setConnectionStatus(`Connecté ${mode}${speedSuffix}`, "ok");
}

function readTempRadioPresetFromUi() {
  const preset = normalizeRadioPreset({
    freq: Number.parseFloat(ui.tempRadioFreq?.value || ""),
    bw: Number.parseFloat(ui.tempRadioBw?.value || ""),
    sf: Number.parseInt(ui.tempRadioSf?.value || "", 10),
    cr: Number.parseInt(ui.tempRadioCr?.value || "", 10),
  });
  if (!preset) {
    throw new Error("Preset OTA temporaire invalide (freq,bw,sf,cr)");
  }
  const timeoutMins = Number.parseInt(ui.tempRadioMins?.value || "", 10);
  if (!Number.isFinite(timeoutMins) || timeoutMins < 1 || timeoutMins > 240) {
    throw new Error("Durée temp invalide (1-240 minutes)");
  }
  return { ...preset, timeoutMins };
}

function applySelfRadioPresetToCache(preset) {
  if (!preset) return;
  if (!lastSelfInfo) lastSelfInfo = {};
  lastSelfInfo.radio_freq = preset.freq;
  lastSelfInfo.radio_bw = preset.bw;
  lastSelfInfo.radio_sf = preset.sf;
  lastSelfInfo.radio_cr = preset.cr;
}

// --- Coordination robuste du basculement de preset radio temporaire (OTA) ---
// L'ancien schéma basculait le companion local sur des sleep fixes en devinant
// l'instant de bascule de la cible (réception variable + délai firmware de
// 2000ms, futureMillis(2000) dans MyMesh.cpp). Sur un nœud lointain, tout écart
// laissait les deux radios sur des presets différents : l'OTA ne démarrait
// jamais et la cible restait bloquée sur le preset court jusqu'au timeout du
// tempradio. On attend désormais l'ACK CLI de la cible (préparé avant sa
// bascule, mais potentiellement encore en vol) puis on sonde la cible EN BOUCLE
// sur le nouveau preset jusqu'à réponse effective, plutôt que de deviner le
// timing.
const TEMP_RADIO_ACK_TIMEOUT_SEC = 10;    // minimum ; l'estimation de route peut l'allonger
const TEMP_RADIO_SWITCH_SETTLE_MS = 3500; // délai firmware futureMillis(2000) + marge radio/loop
const TEMP_RADIO_PROBE_WINDOW_MS = 14000; // fenêtre de sonde par tentative
const TEMP_RADIO_MAX_ATTEMPTS = 3;        // renvois tempradio avant abandon propre

// Sonde la cible SUR LE PRESET COURANT en boucle jusqu'à obtenir une réponse
// (n'importe laquelle — "OK", "Err - admin required", un statut… — toute
// réponse prouve la joignabilité, seul but ici) ou l'expiration de la fenêtre.
// STATUS binaire d'abord (rapide, si la clé complète est résolue), puis repli
// sur "ota status" texte (cibles sans OTA binaire). Ne modifie aucun état cible.
// Le 'reboot' final est la seule étape sans accusé de réception possible : la
// cible redémarre au lieu de répondre. Un unique paquet perdu laissait donc
// l'image vérifiée en attente d'un reset manuel — c'est le cas signalé sur
// Heltec V4 ("pas de reboot à la fin"). On le réémet donc plusieurs fois.
//
// Espacement > 1s obligatoire : le firmware compare le timestamp émetteur (en
// SECONDES) à client->last_timestamp et traite l'égalité comme un doublon, sans
// exécuter la commande. Deux 'reboot' dans la même seconde = un seul pris en
// compte. La commande est idempotente, la réémission est donc sans risque : le
// premier paquet qui arrive redémarre le nœud, les suivants tombent dans le vide.
const REBOOT_SEND_ATTEMPTS = 3;
const REBOOT_SEND_GAP_MS = 2500;

async function sendTargetRebootRepeatedly(
  targetHex,
  attempts = REBOOT_SEND_ATTEMPTS,
  failHint = "redémarre le nœud à la main pour appliquer l'image."
) {
  let delivered = 0;
  for (let i = 0; i < attempts; i += 1) {
    if (i > 0) await sleep(REBOOT_SEND_GAP_MS);
    const err = await retryWhileCompanionBusy(
      () => client.sendRepeaterCmdNoReply(targetHex, "reboot"),
      (e) => e
    );
    if (err) {
      appendLog(`Reboot cible: échec d'émission ${i + 1}/${attempts} (${err}).`);
    } else {
      delivered += 1;
    }
  }
  if (delivered === 0) {
    appendLog(`Reboot cible: aucune émission n'a abouti — ${failHint}`);
  } else {
    appendLog(`Reboot cible: ${delivered}/${attempts} émission(s) envoyée(s).`);
  }
  return delivered > 0;
}

// Une OTA interrompue sans reboot laisse la cible avec, pour ce companion, un
// last_timestamp en avance sur l'heure réelle : chaque requête binaire consomme
// une seconde de getCurrentTimeUnique() côté companion, ~1 s par chunk. Tant que
// le companion tourne, son compteur reste devant et tout passe ; après un reset
// (horloge resynchronisée sur le PC), la cible l'ignore sans rien dire jusqu'à
// ce que l'heure réelle rattrape. last_timestamp ne vit qu'en RAM : un reboot de
// la cible le remet à zéro, et la ramène au passage sur son preset permanent et
// son horloge CPU par défaut. Il n'est sûr que si la session est close : sur
// 'OTA active' / 'armed' / 'staged', un reboot laisserait la session en plan ou
// appliquerait une image.
async function rebootTargetAfterAbortedOta(targetHex, targetFullKeyHex) {
  if (!otaTargetCleanup.abortConfirmed || otaTargetCleanup.endAttempted) {
    appendLog(
      "Nettoyage cible: pas de reboot ("
      + (otaTargetCleanup.endAttempted ? "END déjà émis, une image a pu être validée" : "abort non confirmé")
      + ")."
    );
    return false;
  }
  const cleanFull = normalizeHex(targetFullKeyHex || "");
  let st = null;
  if (cleanFull.length >= 64) {
    st = await getOtaStatusBinary(cleanFull, 2, 4000, { quietMs: OTA_STATUS_QUIET_MS });
  }
  if (!st || st.error) st = await getOtaStatus(targetHex, 8);
  const reply = String(st?.reply || "").trim();
  if (st?.error || !reply || /\b(active|armed|staged)\b/i.test(reply)) {
    appendLog(`Nettoyage cible: pas de reboot, session non close (${st?.error || reply || "réponse vide"}).`);
    return false;
  }
  appendLog(`Nettoyage cible: session close (${reply}), reboot pour effacer l'anti-rejeu et revenir au preset permanent.`);
  return sendTargetRebootRepeatedly(targetHex, 2, "la cible ignorera ce companion après son prochain redémarrage, le temps que l'heure réelle rattrape.");
}

// La fenetre est un budget de DEMARRAGE, pas une limite dure : le timeout
// effectif d'une sonde est un plancher que l'estimation de route du companion
// peut allonger (multihop). On refuse donc d'entamer une tentative quand il
// reste moins que sa duree minimale, et on rapporte le temps reellement passe
// pour que le journal ne mente pas sur la fenetre annoncee.
const PROBE_BINARY_MIN_MS = 3000;
const PROBE_TEXT_MIN_MS = 4000;

async function probeTargetReachable(targetHex, probeKey, windowMs) {
  const tStart = performance.now();
  const tEnd = tStart + windowMs;
  const elapsed = () => (performance.now() - tStart) / 1000;
  let lastErr = "aucune sonde";
  let attempts = 0;

  while (performance.now() < tEnd) {
    // Annulation demandée pendant la sonde : inutile d'épuiser la fenêtre
    // (jusqu'à 14 s par tentative, trois tentatives).
    if (otaCancelRequested) {
      return { ok: false, cancelled: true, error: "annulation demandée", elapsedSec: elapsed() };
    }
    if (probeKey && performance.now() + PROBE_BINARY_MIN_MS <= tEnd) {
      attempts += 1;
      const b = await getOtaStatusBinary(probeKey, 1, PROBE_BINARY_MIN_MS);
      if (!b.error) return { ok: true, via: "binaire", reply: b.reply, elapsedSec: elapsed() };
      lastErr = b.error;
    }
    if (otaCancelRequested) continue;
    if (performance.now() + PROBE_TEXT_MIN_MS > tEnd) break;
    attempts += 1;
    const t = await client.sendRepeaterCmdAndWaitReply(targetHex, "ota status", 4);
    if (!t.error) return { ok: true, via: "texte", reply: t.reply, elapsedSec: elapsed() };
    lastErr = t.error;
    if (performance.now() < tEnd) await sleep(300);
  }

  if (attempts === 0) {
    // Fenetre trop courte pour meme une tentative : le dire plutot que de
    // renvoyer "aucune sonde" comme si la cible etait muette.
    return { ok: false, error: `fenetre de sonde trop courte (${windowMs} ms)`, elapsedSec: elapsed() };
  }
  return { ok: false, error: `${lastErr} (${attempts} sonde(s) en ${elapsed().toFixed(1)}s)`, elapsedSec: elapsed() };
}

async function acquireOtaWakeLock() {
  if (wakeLockSentinel || !navigator.wakeLock?.request) return;
  try {
    wakeLockSentinel = await navigator.wakeLock.request("screen");
    wakeLockSentinel.addEventListener?.("release", () => { wakeLockSentinel = null; });
    appendLog("Verrou d'écran acquis : l'écran ne s'éteindra pas pendant l'OTA.");
  } catch (e) {
    // Refus courant hors HTTPS/localhost, ou onglet en arriere-plan. Non bloquant.
    appendLog(`Verrou d'écran indisponible (${e.message}) — garde l'écran allumé manuellement.`);
  }
}

async function releaseOtaWakeLock() {
  if (!wakeLockSentinel) return;
  try {
    await wakeLockSentinel.release();
  } catch {
    // deja relache par le navigateur
  }
  wakeLockSentinel = null;
}

async function applyTempRadioPresetForOta(targetHex, preset) {
  const oldSelfInfo = await syncSelfInfoFromNode(false);
  const previousLocalPreset = extractRadioPresetFromSelfInfo(oldSelfInfo || lastSelfInfo);
  if (!previousLocalPreset) {
    appendLog("Warning: preset radio client actuel indisponible, restauration finale impossible.");
  }

  // ',ota' : les cibles récentes abandonnent ce preset dès que plus aucune
  // session OTA n'est ouverte depuis 2 min, au lieu d'attendre la durée
  // complète. Les plus anciennes ne lisent que 5 champs et l'ignorent.
  const cmd = `tempradio ${formatRadioValue(preset.freq)},${formatRadioValue(preset.bw)},${preset.sf},${preset.cr},${preset.timeoutMins},ota`;
  appendLog(
    `Applying OTA temp preset: target=${formatRadioValue(preset.freq)}MHz/${formatRadioValue(preset.bw)}kHz/SF${preset.sf}/CR${preset.cr} `
    + `(${preset.timeoutMins} min)`
  );

  // Attendre la réponse CLI "OK - temp params" de la cible. C'est la seule
  // confirmation de bout en bout : le RESP_CODE_SENT du companion confirme la
  // mise en file de la commande, pas sa réception par la cible. Le firmware
  // programme sa bascule à futureMillis(2000) lors du traitement de la commande,
  // mais une réponse multihop peut encore être en vol après cette échéance.
  const ackStartedAt = performance.now();
  const ackRes = await client.sendRepeaterCmdAndWaitReply(targetHex, cmd, TEMP_RADIO_ACK_TIMEOUT_SEC);
  const ackElapsedMs = performance.now() - ackStartedAt;
  if (!ackRes.error) {
    appendLog(
      `Cible a confirmé le tempradio en ${(ackElapsedMs / 1000).toFixed(1)}s `
      + `(route ${ackRes.routeFlood ? "flood" : "directe"}, `
      + `"${String(ackRes.reply || "").trim() || "réponse reçue"}").`
    );
  } else {
    appendLog(
      `Pas d'ACK tempradio après ${(ackElapsedMs / 1000).toFixed(1)}s (${ackRes.error}) — `
      + `commande possiblement encore en file ou perdue ; `
      + "bascule locale puis sonde de joignabilité pour trancher."
    );
  }

  // L'ACK tempradio a pu revenir en flood et faire reapprendre un chemin
  // multi-saut au companion : on re-impose le direct avant la bascule locale,
  // sans quoi les chunks repartiraient vers un relais reste sur le preset
  // standard.
  await reassertDirectPath("tempradio");

  // Laisser la cible exécuter sa bascule différée (~2000ms après sa réponse)
  // avant de basculer le local. La sonde en boucle du caller absorbe tout écart
  // de timing résiduel.
  appendLog(`Attente ${TEMP_RADIO_SWITCH_SETTLE_MS}ms (bascule différée de la cible)...`);
  await sleep(TEMP_RADIO_SWITCH_SETTLE_MS);

  const localRes = await client.setLocalRadioParams(preset.freq, preset.bw, preset.sf, preset.cr, 0);
  if (!localRes.ok) {
    throw new Error(`set radio client échoué: ${localRes.error}`);
  }
  applySelfRadioPresetToCache(preset);
  appendLog("Client radio preset basculé pour OTA.");

  return previousLocalPreset;
}

async function restoreLocalRadioPresetAfterOta(previousPreset) {
  if (!previousPreset) return;
  appendLog(
    `Restauration preset client: ${formatRadioValue(previousPreset.freq)}MHz/${formatRadioValue(previousPreset.bw)}kHz/`
    + `SF${previousPreset.sf}/CR${previousPreset.cr}`
  );
  const res = await client.setLocalRadioParams(
    previousPreset.freq,
    previousPreset.bw,
    previousPreset.sf,
    previousPreset.cr,
    0
  );
  if (!res.ok) {
    throw new Error(res.error || "set radio restore error");
  }
  applySelfRadioPresetToCache(previousPreset);
  appendLog("Preset radio client restauré.");
}

async function restoreTargetRadioPresetAfterFailedOta(targetHex, previousPreset) {
  if (!targetHex || !previousPreset) return;
  const cmd = `tempradio ${formatRadioValue(previousPreset.freq)},${formatRadioValue(previousPreset.bw)},`
    + `${previousPreset.sf},${previousPreset.cr},1`;
  appendLog("Échec OTA: restauration du preset radio de la cible avant celle du client…");
  // Confirmé (plus fire-and-forget) : on attend l'ACK CLI de la cible. Sans ça,
  // le paquet tempradio de restauration peut traîner sur le mesh et arriver
  // PENDANT la tentative d'OTA suivante, refaisant basculer la cible sur le
  // preset standard en plein établissement de lien. Attendre l'ACK garantit
  // qu'il est délivré (et non ré-émis) avant qu'on rende la main.
  // Trois tentatives : sinon la cible reste injoignable sur le preset court
  // jusqu'à l'expiration du tempradio (20 min par défaut). Renvoyer tempradio
  // est sans risque, il ne fait que reprogrammer la même bascule.
  let ackRes = null;
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    ackRes = await client.sendRepeaterCmdAndWaitReply(targetHex, cmd, TEMP_RADIO_ACK_TIMEOUT_SEC);
    if (!ackRes.error) break;
    if (attempt < 3) {
      appendLog(`Restauration cible sans ACK (${ackRes.error}), tentative ${attempt + 1}/3…`);
      await sleep(OTA_STATUS_QUIET_MS);
    }
  }
  if (ackRes.error) {
    throw new Error(`restauration cible non confirmée (${ackRes.error})`);
  }
  // Laisser la bascule différée (~2000ms) s'appliquer avant que le finally
  // n'enchaîne sur la restauration du client.
  await sleep(TEMP_RADIO_SWITCH_SETTLE_MS);
  appendLog(`Preset radio cible restauré après échec OTA ("${String(ackRes.reply || "").trim() || "OK"}").`);
}

function attachClientDebugHooks(c) {
  c.onEvent = (type, payload) => {
    if (type === "contact_msg_recv" && payload?.txt_type === 1) {
      const txt = String(payload.text || "").trim();
      if (txt.startsWith("[OTA]")) {
        appendLog(`RX OTA: ${payload.pubkey_prefix} ${txt}`);
      }
    }
  };
  c.onDisconnected = () => {
    if (client !== c) return;
    setConnectionStatus("Connexion perdue", "err");
    // Sans ca, la boucle OTA continuait a alimenter un transport mort jusqu'a
    // epuisement des retries, en affichant une progression qui n'existait plus.
    if (otaRunning && !otaCancelRequested) {
      otaCancelRequested = true;
      setOtaStatus("Lien companion perdu — annulation…");
      appendLog("Lien avec le companion perdu : annulation de l'OTA en cours.");
    }
    updateButtons();
  };
}

// Un client qui échoue à se connecter n'est jamais rangé dans `client` : sans
// fermeture explicite, le lien GATT, le WebSocket du pont ou le port série
// restaient ouverts (et le port « déjà ouvert » à la tentative suivante).
async function connectOrDispose(c, connect) {
  try {
    await connect();
  } catch (e) {
    try { await c.disconnect(); } catch {}
    throw e;
  }
}

async function connectClientViaBle() {
  if (!("bluetooth" in navigator)) {
    throw new Error("Web Bluetooth non supporté par ce navigateur");
  }
  appendLog("Tentative de connexion Web Bluetooth...");
  const device = await navigator.bluetooth.requestDevice({
    filters: [{ services: [MESHCORE_BLE_SERVICE_UUID] }],
  });
  const c = new MeshCoreSerialClient(appendLog);
  attachClientDebugHooks(c);
  await connectOrDispose(c, () => c.connectBle(device));
  client = c;
  appendLog(`BLE connecté (${device.name || "MeshCore"}).`);
}

function parseTcpTarget(raw) {
  const s = String(raw || "").trim();
  if (!s) throw new Error("Renseigne l'adresse du companion (host:port)");
  let host = s;
  let port = 5000;
  const v6 = s.match(/^\[([^\]]+)\]:(\d+)$/); // [ipv6]:port
  if (v6) {
    host = v6[1];
    port = Number(v6[2]);
  } else {
    const idx = s.lastIndexOf(":");
    // Only treat the trailing part as a port if there is a single ':'.
    if (idx > 0 && s.indexOf(":") === idx) {
      host = s.slice(0, idx);
      port = Number(s.slice(idx + 1)) || 5000;
    }
  }
  if (!host) throw new Error("hôte companion invalide");
  if (!(port > 0 && port < 65536)) throw new Error("port companion invalide");
  return { host, port };
}

async function connectClientViaTcp() {
  if (!("WebSocket" in window)) {
    throw new Error("WebSocket non supporté par ce navigateur");
  }
  const { host, port } = parseTcpTarget(ui.tcpTarget?.value);
  appendLog(`Tentative de connexion TCP via pont local (${host}:${port})...`);
  const c = new MeshCoreSerialClient(appendLog);
  attachClientDebugHooks(c);
  await connectOrDispose(c, () => c.connectTcp(host, port));
  client = c;
  appendLog(`Companion TCP connecté (${host}:${port}).`);
}

async function connectClientWithBestUsbTransport(baudrate) {
  const preference = getUsbBrowserPreference();
  let serialErr = null;
  let usbErr = null;

  if (preference === "webserial") {
    if (!("serial" in navigator)) {
      throw new Error("Web Serial non supporté par ce navigateur desktop");
    }
    appendLog("Plateforme détectée: desktop, Web Serial forcé.");
    appendLog("Tentative de connexion Web Serial...");
    const port = await navigator.serial.requestPort();
    const c = new MeshCoreSerialClient(appendLog);
    attachClientDebugHooks(c);
    await connectOrDispose(c, () => c.connectSerial(port, baudrate));
    client = c;
    appendLog("USB série connecté via Web Serial.");
    return;
  }

  if (preference === "webusb") {
    if (!("usb" in navigator)) {
      throw new Error("WebUSB non supporté par ce navigateur Android");
    }
    appendLog("Plateforme détectée: Android, WebUSB forcé.");
    appendLog("Tentative de connexion WebUSB...");
    const device = await navigator.usb.requestDevice({ filters: WEBUSB_DEVICE_FILTERS });
    const c = new MeshCoreSerialClient(appendLog);
    attachClientDebugHooks(c);
    await connectOrDispose(c, () => c.connectWebUsb(device, baudrate));
    client = c;
    appendLog(`USB connecté via WebUSB (${formatUsbDeviceLabel(device)}).`);
    return;
  }

  if ("serial" in navigator) {
    try {
      appendLog("Tentative de connexion Web Serial...");
      const port = await navigator.serial.requestPort();
      const c = new MeshCoreSerialClient(appendLog);
      attachClientDebugHooks(c);
      await connectOrDispose(c, () => c.connectSerial(port, baudrate));
      client = c;
      appendLog("USB série connecté via Web Serial.");
      return;
    } catch (e) {
      serialErr = e;
      appendLog(`Web Serial indisponible: ${e.message}`);
    }
  } else {
    appendLog("Web Serial non supporté par ce navigateur.");
  }

  if (!("usb" in navigator)) {
    throw serialErr || new Error("WebUSB non supporté par ce navigateur");
  }

  appendLog("Tentative de connexion WebUSB...");
  try {
    const device = await navigator.usb.requestDevice({ filters: WEBUSB_DEVICE_FILTERS });
    const c = new MeshCoreSerialClient(appendLog);
    attachClientDebugHooks(c);
    await connectOrDispose(c, () => c.connectWebUsb(device, baudrate));
    client = c;
    appendLog(`USB connecté via WebUSB (${formatUsbDeviceLabel(device)}).`);
  } catch (e) {
    usbErr = e;
    throw serialErr || usbErr;
  }
}

async function connectClientSelectedTransport(mode, baudrate) {
  if (mode === "ble") {
    await connectClientViaBle();
    return;
  }
  if (mode === "tcp") {
    await connectClientViaTcp();
    return;
  }
  await connectClientWithBestUsbTransport(baudrate);
}

ui.connectBtn.addEventListener("click", async () => {
  if (otaRunning) return;

  try {
    const mode = String(ui.connectionMode?.value || "usb");
    if (mode === "ble") {
      if (!("bluetooth" in navigator)) {
        appendLog("Web Bluetooth non supporté par ce navigateur.");
        return;
      }
    } else if (mode === "tcp") {
      if (!("WebSocket" in window)) {
        appendLog("WebSocket non supporté par ce navigateur.");
        return;
      }
    } else if (!("serial" in navigator) && !("usb" in navigator)) {
      appendLog("Ni Web Serial ni WebUSB ne sont supportés par ce navigateur.");
      return;
    }
    const baudrate = Number.parseInt(ui.baudrate.value, 10) || 115200;
    await connectClientSelectedTransport(mode, baudrate);
    await initClientSession(baudrate);
  } catch (e) {
    appendLog(`Connexion impossible: ${e.message}`);
    setConnectionStatus("Connexion échouée", "err");
    if (client) {
      await client.disconnect();
      client = null;
    }
  } finally {
    updateButtons();
  }
});

ui.disconnectBtn.addEventListener("click", async () => {
  if (otaRunning) return;
  if (client) {
    await client.disconnect();
    client = null;
  }
  lastSelfInfo = null;
  otaCompleted = false;
  setConnectionStatus("Non connecté");
  ui.selfName.textContent = "Nœud: -";
  ui.selfKey.textContent = "PubKey: -";
  if (ui.selfRadio) ui.selfRadio.textContent = "Radio: -";
  resetTargetRepeaterSelect();
  forcedDirectPath = null;
  if (ui.targetKey) ui.targetKey.value = "";
  updateTargetPathLine();
  if (ui.autoTune?.checked) applyAutoOtaSettings("disconnect");
  appendLog("Déconnecté.");
  updateButtons();
});

ui.cancelOtaBtn.addEventListener("click", () => {
  if (!otaRunning) return;
  otaCancelRequested = true;
  setOtaStatus("Annulation demandée...");
  appendLog("Annulation OTA demandée.");
});

if (ui.targetFilter) {
  ui.targetFilter.addEventListener("input", () => {
    renderTargetRepeaterSelect();
  });
  ui.targetFilter.addEventListener("keydown", (event) => {
    if (event.key !== "Enter") return;
    const matches = getFilteredRepeaterTargets();
    if (matches.length !== 1) return;
    event.preventDefault();
    renderTargetRepeaterSelect(matches[0].key);
    ui.targetSelect?.dispatchEvent(new Event("change"));
  });
}

if (ui.clearTargetFilterBtn) {
  ui.clearTargetFilterBtn.addEventListener("click", () => {
    if (ui.targetFilter) {
      ui.targetFilter.value = "";
      renderTargetRepeaterSelect();
      ui.targetFilter.focus();
    }
  });
}

if (ui.targetSelect) {
  ui.targetSelect.addEventListener("change", () => {
    const selected = normalizeHex(ui.targetSelect.value || "");
    if (selected.length >= 12 && ui.targetKey) {
      ui.targetKey.value = selected;
    }
    if (selected.length >= 12) {
      appendLog(`Cible OTA sélectionnée: ${targetKeyPreview(selected)}`);
    }
    updateTargetPathLine();
    updateButtons();
  });
}

if (ui.rebootBtn) {
  ui.rebootBtn.addEventListener("click", async () => {
    if (!client || !client.connected) {
      showToast("Connecte d'abord un appareil", "err");
      return;
    }
    const targetHex = getSelectedTargetHex();
    if (!targetHex || targetHex.length < 12) {
      showToast("Sélectionne d'abord une cible", "err");
      return;
    }
    const label = ui.targetSelect?.options[ui.targetSelect.selectedIndex]?.textContent?.trim()
      || targetKeyPreview(targetHex);
    const confirmed = await showConfirm(`Redémarrer ${label} ?`);
    if (!confirmed) return;

    ui.rebootBtn.disabled = true;
    try {
      const res = await sendRemoteReboot(targetHex);
      if (res.error) {
        showToast(`Reboot échoué: ${res.message}`, "err");
      } else {
        showToast("Commande reboot envoyée", "ok");
      }
    } finally {
      ui.rebootBtn.disabled = false;
    }
  });
}

if (ui.clearLogBtn) {
  ui.clearLogBtn.addEventListener("click", () => {
    ui.log.value = "";
  });
}

// Copier-coller un journal de 200 000 caracteres est impraticable sur mobile :
// on propose le telechargement direct.
if (ui.saveLogBtn) {
  ui.saveLogBtn.addEventListener("click", () => {
    try {
      const stamp = new Date().toISOString().replace(/[-:]/g, "").replace(/\..+$/, "");
      const blob = new Blob([ui.log.value], { type: "text/plain;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `meshcore-ota-${stamp}.log`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      // Liberer immediatement casserait le telechargement sur certains
      // navigateurs : on laisse un tour de boucle.
      setTimeout(() => URL.revokeObjectURL(url), 10000);
      showToast("Journal enregistré", "ok");
    } catch (e) {
      showToast(`Enregistrement impossible: ${e.message}`, "err");
    }
  });
}

if (ui.copyLogBtn) {
  ui.copyLogBtn.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(ui.log.value);
      showToast("Journal copié", "ok");
    } catch (e) {
      showToast(`Copie impossible: ${e.message}`, "err");
    }
  });
}

// Verification manuelle : impose le chemin direct puis sonde la cible sur le
// preset COURANT. Une reponse quelconque prouve que les deux sens fonctionnent
// sans relais - le seul test possible du sens cible -> companion, dont le
// out_path n'est pas reecrivable a distance.
if (ui.checkPathBtn) {
  ui.checkPathBtn.addEventListener("click", async () => {
    if (!client || !client.connected || otaRunning) return;
    const targetHex = getSelectedTargetHex();
    if (targetHex.length < 12) {
      showToast("Sélectionne d'abord une cible", "err");
      return;
    }
    ui.checkPathBtn.disabled = true;
    try {
      const fullKey = await client.resolveTargetFullKeyForBinary(targetHex);
      // Photographier avant l'amorçage, qui purge le chemin : c'est cet état-là
      // que la restauration finale doit remettre.
      if (fullKey) await snapshotOriginalTargetPath(fullKey);
      const primed = await primeReturnPath(targetHex, fullKey, "vérification");
      if (ui.forceDirectPath?.checked) {
        if (!fullKey) {
          throw new Error("clé complète de la cible non résolue (rafraîchis la liste)");
        }
        await forceDirectPathToTarget(fullKey, "vérification");
      }
      appendLog("Vérification du lien direct : sonde de la cible…");
      const probe = primed.ok ? primed : await probeTargetReachable(targetHex, fullKey, 10000);
      if (probe.ok) {
        appendLog(
          `Lien direct OK (via ${probe.via}`
          + `${probe.reply ? ` : ${String(probe.reply).trim()}` : ""}).`
        );
        showToast("Cible joignable en direct", "ok");
      } else {
        appendLog(
          `Cible muette en direct 0 saut (${probe.error}). Causes usuelles : hors de portee `
          + "radio directe, chemin de retour perime cote repeteur (un login en flood le purge), "
          + "ou droits admin requis pour repondre."
        );
        showToast("Pas de réponse en direct", "err");
      }
    } catch (e) {
      appendLog(`Vérification du lien direct échouée: ${e.message}`);
      showToast(`Vérification échouée: ${e.message}`, "err");
    } finally {
      // La verification ne doit rien laisser derriere elle.
      try {
        await restoreTargetContactPath();
        await restoreUnusedPathSnapshot();
      } catch (pathErr) {
        appendLog(`Warning: restauration du chemin echouee (${pathErr.message}).`);
      }
      updateButtons();
    }
  });
}

if (ui.forceDirectPath) {
  ui.forceDirectPath.addEventListener("change", () => {
    appendLog(
      ui.forceDirectPath.checked
        ? "Chemin direct 0 saut : activé (recommandé pour l'OTA)."
        : "Chemin direct 0 saut : DÉSACTIVÉ — les paquets suivront le chemin mémorisé, "
          + "multi-saut le cas échéant, et l'OTA échouera si la cible n'est pas joignable ainsi."
    );
    updateButtons();
  });
}

if (ui.refreshTargetsBtn) {
  ui.refreshTargetsBtn.addEventListener("click", async () => {
    if (!client || !client.connected || otaRunning) return;
    await refreshKnownRepeaters(true);
  });
}

ui.startOtaBtn.addEventListener("click", async () => {
  appendLog("Lancer OTA: clic détecté.");
  if (!client || !client.connected) {
    appendLog(`Lancer OTA: abandon, connexion inactive (client=${Boolean(client)}, connected=${Boolean(client?.connected)}).`);
    return;
  }
  if (otaRunning || otaStarting) {
    appendLog("Lancer OTA: ignoré, OTA déjà en cours.");
    return;
  }

  const file = ui.firmwareFile.files && ui.firmwareFile.files[0];
  if (!file) {
    appendLog("Lancer OTA: aucun firmware sélectionné (.bin/.bin.gz/.uf2).");
    return;
  }
  appendLog(`Lancer OTA: préparation du fichier ${file.name}.`);

  let firmwareInfo;
  let firmwareVariants;
  let firmware;
  let firmwareMd5;
  otaStarting = true;
  updateButtons();
  try {
    // Conversion et gzip ont deja ete faits a la selection du fichier (en
    // silence) : prepareFirmware ne refait que ce qui manque, ici les MD5.
    const prepared = await prepareFirmware(file, { withMd5: true });
    firmwareInfo = prepared.info;
    appendLog(`Lancer OTA: ${describePreparedFirmware(file)}`);
    firmwareVariants = prepared.variants;
    // Forme par défaut (métriques initiales) : gzip si disponible, comme les
    // cibles historiques ; le choix définitif se fait sur la réponse START.
    const preferred = firmwareVariants.gz || firmwareVariants.raw;
    if (!preferred) {
      throw new Error("aucune forme de firmware exploitable");
    }
    firmware = preferred.bytes;
    firmwareMd5 = preferred.md5;
    appendLog(
      "Lancer OTA: payload prêt ("
      + (firmwareVariants.raw ? `bin ${formatByteCount(firmwareVariants.raw.bytes.length)}` : "bin indisponible")
      + (firmwareVariants.gz ? `, bin.gz ${formatByteCount(firmwareVariants.gz.bytes.length)}` : ", gzip indisponible")
      + ") — choix final après sonde de la cible."
    );
  } catch (e) {
    appendLog(`Préparation firmware échouée: ${e.message}`);
    otaStarting = false;
    updateButtons();
    return;
  }

  otaStarting = false;
  otaRunning = true;
  otaCancelRequested = false;
  otaCompleted = false;
  otaTargetCleanup.abortAttempted = false;
  otaTargetCleanup.abortConfirmed = false;
  otaTargetCleanup.endAttempted = false;
  otaTargetCleanup.sessionLeftOpen = false;
  await acquireOtaWakeLock();
  updateButtons();
  setProgress(0);
  setProgressIndeterminate();
  setOtaStatus("Démarrage OTA…");
  ui.metricsLine.textContent = "OTA en cours…";

  let restoreClientPreset = null;
  let restoreTuningParams = null;
  let restoreCompanionRxps = false;
  let activeTargetHex = "";
  // Vrai seulement si la cible a été effectivement jointe sur le preset
  // temporaire. Conditionne la restauration cible du finally : si on ne l'a
  // jamais jointe, envoyer une commande de restauration est futile (elle
  // n'arrivera pas) ET dangereux (le paquet peut traîner et percuter une
  // tentative ultérieure en la refaisant basculer sur standard).
  let targetReachedOnTemp = false;
  // Identité du companion figée au lancement : c'est la clé de l'enregistrement
  // de restauration, qui ne doit pas dépendre de ce que devient lastSelfInfo.
  const companionKey = currentCompanionKey();
  // Cible dont le chemin d'origine a été noté dans cet enregistrement.
  let pathNoteKey = "";

  try {
    const selectedTargetHex = getSelectedTargetHex();
    if (selectedTargetHex.length < 12) {
      throw new Error("Sélectionne un répéteur cible ou renseigne une pubkey manuelle (>=12 hex).");
    }
    activeTargetHex = selectedTargetHex;

    // GARDE-FOU IMAGE : un .bin qui se présente comme une image ESP32 (magic
    // 0xE9) doit être une APPLICATION. L'image « fusionnée » (bootloader + table
    // de partitions + app, flashée par USB à l'offset 0) et le bootloader seul
    // commencent aussi par 0xE9 ; écrits dans la partition applicative, ils
    // coûtent un transfert complet pour finir refusés, ou pire. Contrôle
    // purement local, avant d'émettre quoi que ce soit.
    if (firmwareVariants.raw && (firmwareInfo?.sourceFormat === "bin" || firmwareInfo?.sourceFormat === "bin.gz")) {
      const esp = classifyEsp32Image(firmwareVariants.raw.bytes);
      if (esp.kind === "esp32-merged") {
        throw new Error(
          "Image refusée : c'est une image ESP32 « fusionnée » (bootloader + table de partitions + "
          + "application, celle qu'on flashe par USB à l'offset 0). L'OTA n'écrit que la partition "
          + "applicative : choisis le firmware.bin de l'application seule."
        );
      }
      if (esp.kind === "esp32-not-app") {
        appendLog("ATTENTION : image ESP32 (magic 0xE9) sans descripteur d'application — bootloader ou image tronquée ?");
        const go = await showConfirm(
          "Ce fichier commence comme une image ESP32 (0xE9) mais ne contient pas de descripteur "
          + "d'application : c'est probablement un bootloader, pas un firmware. L'envoyer quand même ?"
        );
        if (!go) {
          throw new Error("Image refusée : pas une application ESP32 (descripteur d'application absent).");
        }
        appendLog("Dérogation : envoi confirmé par l'utilisateur malgré l'absence de descripteur d'application.");
      } else if (esp.kind === "esp32-app") {
        appendLog("Image ESP32 : application reconnue (magic 0xE9 + descripteur d'application).");
      }
    }

    // GARDE-FOU PRESET LENT : sans preset temporaire, tout le transfert se fait
    // sur le preset courant, airtime factor à 0. Sur un preset lent, c'est une
    // émission quasi continue pendant des dizaines de minutes sur le canal du
    // mesh — hors duty-cycle réglementaire, et le mesh local est gêné d'autant.
    if (!ui.useTempRadio?.checked) {
      const curPreset = extractRadioPresetFromSelfInfo(lastSelfInfo);
      const curProfile = curPreset ? estimateOtaRadioProfile(curPreset.bw, curPreset.sf, curPreset.cr) : null;
      const estSec = curPreset
        ? estimateOtaTransferSeconds(firmware.length, curProfile?.chunkBinary, curPreset)
        : null;
      if (estSec) {
        appendLog(`Durée estimée du transfert sur le preset courant (${formatRadioPresetText(curPreset)}) : ~${formatDuration(estSec)}.`);
      }
      if (estSec && curProfile && (curProfile.airFactor > 2.5 || estSec > 15 * 60)) {
        appendLog(
          "ATTENTION : aucun preset OTA temporaire sur un preset lent — le companion va émettre presque "
          + `en continu pendant ~${formatDuration(estSec)} sur le canal du mesh (duty-cycle réglementaire `
          + "dépassé, mesh local perturbé). Active le preset OTA temporaire si la cible est en portée directe."
        );
        const go = await showConfirm(
          `Aucun preset OTA temporaire : le transfert se fera sur le preset courant, lent `
          + `(${formatRadioPresetText(curPreset)}), soit ~${formatDuration(estSec)} d'émission quasi continue `
          + "sur le canal du mesh (duty-cycle dépassé). Continuer quand même ?"
        );
        if (!go) {
          throw new Error("OTA non lancée : preset lent sans preset OTA temporaire (refusé par l'utilisateur).");
        }
      }
    }

    appendLog(timerWorkerActive()
      ? "Cadence : minuterie en Web Worker (non bridée si l'onglet passe en arrière-plan)."
      : "Cadence : minuterie de la page (Web Worker indisponible) — garde l'onglet au premier plan pendant le transfert.");

    // Une restauration ratée au lancement précédent (sans reconnexion depuis)
    // attend encore : on la retente avant de modifier quoi que ce soit, sinon
    // le preset « d'origine » relevé plus bas serait le preset temporaire.
    if (!pendingRestoreIsEmpty(loadPendingRestore(companionKey))) {
      try {
        await recoverPendingCompanionRestore(lastSelfInfo);
      } catch (e) {
        appendLog(`Restauration en attente non aboutie: ${e.message}`);
      }
    }

    // ETAPE RECEPTION COMPANION : RXPS et LNA du FEM sont persistés sous des clés
    // que plusieurs firmwares partagent, donc un réglage laissé par une image
    // précédente survit au reflash sans se voir. Sur un lien faible il fait perdre
    // les réponses de la cible (login et pings passent encore). On l'affiche, et
    // on coupe le RXPS avant le login : il gêne déjà la réception de sa réponse.
    try {
      const vars = await client.getCustomVars();
      if (vars && ("rxps" in vars || "fem_rxgain" in vars)) {
        const rxpsOn = vars.rxps === "1";
        const femBypass = vars.fem_rxgain === "0";
        appendLog(
          `Réception companion: RXPS ${"rxps" in vars ? (rxpsOn ? `actif (niveau ${vars.rxps_level ?? "?"})` : "inactif") : "n/a"}, `
          + `LNA FEM ${"fem_rxgain" in vars ? (femBypass ? "en bypass" : "actif") : "n/a"}.`
        );
        if (rxpsOn && ui.suspendCompanionRxps?.checked) {
          notePendingRestore({ rxps: true }, companionKey);
          const r = await client.setCustomVar("rxps", "0");
          if (r.ok) {
            restoreCompanionRxps = true;
            appendLog("RXPS companion coupé pour la durée de l'OTA (réception continue), réactivé à la fin.");
          } else {
            appendLog(`Warning: RXPS companion non coupé (${r.error}) — les réponses de la cible risquent de se perdre sur un lien faible.`);
          }
        } else if (rxpsOn) {
          appendLog("Warning: RXPS companion actif — sur un lien faible, des réponses de la cible seront perdues.");
        }
        if (femBypass) {
          appendLog(
            "Warning: LNA du FEM companion en bypass — plusieurs dB de sensibilité en moins sur les liens longs. "
            + "Active-le dans l'appli (variable fem_rxgain = 1) si la cible est loin."
          );
        }
      }
    } catch (e) {
      appendLog(`Réception companion non vérifiée: ${e.message}`);
    }

    // ETAPE CHEMIN (1/2) : photographier le chemin d'origine AVANT tout ce qui
    // peut le réécrire (login rattrapé en flood, amorçage), pour que la
    // restauration finale remette bien celui de l'utilisateur. L'amorçage et le
    // forçage du direct viennent après le login (étape 2/2).
    let fullKeyForPath = null;
    if (ui.forceDirectPath?.checked) {
      fullKeyForPath = await client.resolveTargetFullKeyForBinary(selectedTargetHex);
      if (!fullKeyForPath) {
        throw new Error(
          "Impossible de resoudre la cle complete de la cible pour imposer le chemin direct. "
          + "Rafraichis la liste des repeteurs, ou renseigne la cle 64 hex."
        );
      }
      const snap = await snapshotOriginalTargetPath(fullKeyForPath);
      // Le forçage (0 saut) et l'amorçage (purge) réécrivent ce chemin dans la
      // flash du companion : on note l'original pour le remettre aussi après un
      // plantage. S'il est déjà noté (restauration précédente ratée), c'est lui
      // l'original — ce qu'on vient de lire est le chemin forcé.
      if (snap && ui.restorePathAfter?.checked) {
        const noted = loadPendingRestore(companionKey)?.paths?.[snap.fullKey];
        if (noted && isValidPathLen(Number(noted.prevLen))) {
          snap.prevLen = Number(noted.prevLen);
          snap.prevPath = hexToBytes(normalizeHex(noted.prevPath || ""));
        } else {
          notePendingRestore(
            { paths: { [snap.fullKey]: { prevLen: snap.prevLen, prevPath: bytesToHex(snap.prevPath) } } },
            companionKey
          );
        }
        pathNoteKey = snap.fullKey;
      }
    } else {
      const known = lookupCachedContact(selectedTargetHex);
      if (known) {
        appendLog(
          `Forcage du chemin direct desactive - chemin utilise : ${describeContactPath(known)}.`
        );
      }
    }

    const autoSettings = ui.autoTune?.checked ? recalcAutoFromCurrentSelection("ota-start") : null;
    const manualChunk = Number.parseInt(ui.chunkSize.value, 10) || 64;
    const manualAck = Number.parseInt(ui.ackEvery.value, 10) || 1;
    const manualNoAckGap = Math.max(0, Number.parseInt(ui.noAckGap.value, 10) || 0);
    const manualCheckpoint = Math.max(1000, Number.parseInt(ui.checkpointTimeout.value, 10) || 1000);
    const manualStatusTimeout = Math.max(1200, Math.round(manualCheckpoint * 1.5));

    const params = {
      targetHex: selectedTargetHex,
      firmware,
      firmwareMd5,
      firmwareVariants,
      chunkSizeInput: autoSettings ? autoSettings.chunkSize : manualChunk,
      ackEveryInput: autoSettings ? autoSettings.ackEvery : manualAck,
      noAckGapMs: autoSettings ? autoSettings.noAckGapMs : manualNoAckGap,
      checkpointTimeoutMs: autoSettings ? autoSettings.checkpointTimeoutMs : manualCheckpoint,
      statusTimeoutMs: autoSettings ? autoSettings.statusTimeoutMs : manualStatusTimeout,
      ackSettleGapMs: autoSettings
        ? autoSettings.ackSettleGapMs
        : Math.round(clamp(manualNoAckGap * 0.5, 10, 200)),
      radioProfile: autoSettings ? autoSettings.profile : null,
    };
    if (firmwareInfo?.sourceFormat === "uf2") {
      appendLog(
        `Firmware: ${file.name} (${formatByteCount(firmwareInfo.originalSize)}) `
        + `-> bin ${formatByteCount(firmwareInfo.extractedSize)}`
        + (firmwareVariants.gz ? ` (+ forme gzip ${formatByteCount(firmwareVariants.gz.bytes.length)})` : "")
      );
    } else {
      appendLog(`Firmware: ${file.name} (source ${firmwareInfo?.sourceFormat || "bin"} ${formatByteCount(firmwareInfo?.originalSize || firmware.length)})`);
    }
    // Les cibles récentes annoncent leur disposition ('vtor=') et l'image est
    // vérifiée contre elle après START. Pour les plus anciennes, l'afficher
    // reste le seul garde-fou : une erreur coûte un transfert complet.
    const layoutVtor = rp2040ImageVectorTable(firmwareVariants?.raw?.bytes);
    if (layoutVtor) {
      appendLog(`Image RP2040 : disposition ${describeRp2040Layout(layoutVtor)} — doit correspondre à la cible.`);
    }
    updatePlanLine(true);

    const password = String(ui.targetPassword.value || "").trim();
    if (password.length > 0) {
      setOtaStatus("Authentification...");
      appendLog("Tentative de login...");
      const fullKeyForLogin = await client.resolveTargetFullKeyForBinary(params.targetHex);
      if (!fullKeyForLogin) {
        throw new Error("Impossible de résoudre la clé complète de la cible pour login. Renseigne la clé 64 hex.");
      }
      const loginRes = await loginWithPathRecovery(fullKeyForLogin, password);
      if (!loginRes.ok) {
        // Un login refuse ne produit AUCUNE reponse cote repeteur (handleLoginReq
        // renvoie 0) : timeout ici ne veut donc pas dire "paquet perdu".
        const silent = String(loginRes.error || "").includes("timeout");
        const selfPreset = extractRadioPresetFromSelfInfo(lastSelfInfo);
        throw new Error(
          `Authentification échouée: ${loginRes.error}`
          + (silent
            ? " — un répéteur ne répond RIEN à un login refusé, donc ce timeout n'est pas "
              + "forcément une perte de paquet. Causes possibles : preset radio client != preset "
              + `de la cible (client actuellement sur ${selfPreset ? formatRadioPresetText(selfPreset) : "preset inconnu"}), `
              + "mot de passe admin invalide, horodatage <= dernier vu pour ce client "
              + "(anti-rejeu ; voir la ligne 'Horloge noeud' du log), ou route injoignable "
              + "meme apres purge du chemin."
            : "")
        );
      }
      appendLog(`Login OK${loginRes.is_admin ? " (admin)" : ""}`);
      await reassertDirectPath("post-login");
    }

    // ETAPE CHEMIN (2/2) : amorcer le chemin retour puis imposer le direct 0 saut,
    // avant les commandes OTA. Après le login : une cible qui n'a pas encore ce
    // client dans son ACL ne peut pas déchiffrer la requête d'amorçage. Amorcer
    // AVANT de forcer : l'amorçage purge puis réapprend le chemin.
    if (fullKeyForPath) {
      setOtaStatus("Chemin direct vers la cible…");
      await primeReturnPath(selectedTargetHex, fullKeyForPath, "avant OTA");
      await forceDirectPathToTarget(fullKeyForPath, "ota-start");
    }

    // Booste le budget d'airtime du companion local le temps de l'OTA (réglage
    // par USB, restauré en fin de transfert). Sans ça, le duty cycle par défaut
    // plafonne le débit radio bien en dessous de l'airtime réel des chunks.
    try {
      const tuning = await client.getTuningParams();
      if (tuning && tuning.airtime_factor > OTA_AIRTIME_FACTOR) {
        notePendingRestore({ tuning }, companionKey);
        const set = await client.setTuningParams(tuning.rx_delay_base, OTA_AIRTIME_FACTOR);
        if (set.ok) {
          restoreTuningParams = tuning;
          appendLog(
            `Airtime factor companion: ${tuning.airtime_factor} -> ${OTA_AIRTIME_FACTOR} `
            + `(duty ${Math.round(100 / (1 + tuning.airtime_factor))}% -> ${Math.round(100 / (1 + OTA_AIRTIME_FACTOR))}%, durée de l'OTA)`
          );
        } else {
          appendLog(`Airtime factor companion non ajusté: ${set.error}`);
        }
      } else if (!tuning) {
        appendLog("Airtime factor companion: lecture non supportée, réglage inchangé.");
      }
    } catch (e) {
      appendLog(`Airtime factor companion non ajusté: ${e.message}`);
    }

    if (ui.useTempRadio?.checked) {
      const tempPreset = readTempRadioPresetFromUi();
      const probeKey = await client.resolveTargetFullKeyForBinary(params.targetHex);

      // GARDE-FOU DURÉE : le preset temporaire expire de lui-même côté cible. S'il
      // est plus court que le transfert, la cible repart sur son preset permanent
      // en plein envoi. On allonge donc la durée demandée (marge de 50 % + 2 min
      // pour la bascule, les sondes et le END), dans la limite acceptée (240 min).
      {
        const tempProfile = estimateOtaRadioProfile(tempPreset.bw, tempPreset.sf, tempPreset.cr);
        const planChunk = ui.autoTune?.checked ? tempProfile?.chunkBinary : params.chunkSizeInput;
        const estSec = estimateOtaTransferSeconds(firmware.length, planChunk, tempPreset);
        if (estSec) {
          const neededMins = Math.ceil(((estSec * 1.5) + 120) / 60);
          appendLog(
            `Durée estimée du transfert sur le preset temporaire : ~${formatDuration(estSec)} `
            + `(${formatByteCount(firmware.length)}).`
          );
          if (neededMins > tempPreset.timeoutMins) {
            const extended = Math.min(240, neededMins);
            appendLog(
              `Durée du preset temporaire allongée de ${tempPreset.timeoutMins} à ${extended} min `
              + "pour couvrir le transfert (il expirerait en plein envoi)."
            );
            if (neededMins > extended) {
              appendLog(
                `ATTENTION : même à ${extended} min (maximum), le preset temporaire risque d'expirer avant la fin `
                + `(~${neededMins} min nécessaires). Choisis un preset OTA plus rapide.`
              );
            }
            tempPreset.timeoutMins = extended;
          }
        }
      }

      // Bascule + vérification EN BOUCLE sur le preset temporaire. On ne devine
      // plus l'instant de bascule de la cible : on la sonde jusqu'à réponse, et
      // si elle reste muette on rejoue toute la séquence tempradio. Après
      // épuisement des tentatives on abandonne PROPREMENT (le finally restaure
      // les presets) au lieu de lancer l'OTA à l'aveugle sur un lien désynchro
      // et de laisser la cible bloquée sur le preset court jusqu'au timeout.
      setOtaStatus("Bascule radio de la cible…");
      const presetBefore = extractRadioPresetFromSelfInfo(lastSelfInfo);
      if (presetBefore) notePendingRestore({ preset: presetBefore }, companionKey);
      // Le preset à remettre est celui de l'enregistrement s'il en porte un : il
      // n'est jamais écrasé, alors que le companion peut être resté sur le preset
      // temporaire d'un lancement précédent dont la restauration a échoué.
      const applyTempPreset = async () => {
        const previous = await applyTempRadioPresetForOta(params.targetHex, tempPreset);
        return normalizeRadioPreset(loadPendingRestore(companionKey)?.preset) || previous;
      };
      restoreClientPreset = await applyTempPreset();

      setOtaStatus("Vérification de la cible…");
      let reached = null;
      for (let attempt = 1; attempt <= TEMP_RADIO_MAX_ATTEMPTS; attempt += 1) {
        // Annulation pendant la bascule : sortir avant d'amorcer ou de sonder
        // (le finally restaure les presets, aucune session n'est encore ouverte).
        if (otaCancelRequested) throw new Error("OTA annulée.");
        // Sur le preset temporaire, aucun relais n'ecoute : un flood y est
        // forcement direct. C'est donc le moment ideal pour aligner le chemin
        // de retour du repeteur. Une reponse vaut sonde, on ne la refait pas.
        // Seulement si le forçage est actif : l'amorçage purge le chemin, et
        // rien ne le restaurerait sinon (sans réponse, il resterait inconnu et
        // tout le transfert partirait en flood).
        const primed = ui.forceDirectPath?.checked
          ? await primeReturnPath(params.targetHex, probeKey, `preset temporaire ${attempt}`)
          : { ok: false };
        await reassertDirectPath("post-amorcage");
        const probe = primed.ok ? primed : await probeTargetReachable(
          params.targetHex,
          probeKey,
          TEMP_RADIO_PROBE_WINDOW_MS
        );
        if (probe.ok) {
          appendLog(
            `Cible joignable sur le preset temporaire (tentative ${attempt}/${TEMP_RADIO_MAX_ATTEMPTS}, via ${probe.via}`
            + `${probe.reply ? ` : ${String(probe.reply).trim()}` : ""}).`
          );
          reached = probe;
          targetReachedOnTemp = true;
          break;
        }
        if (otaCancelRequested || probe.cancelled) throw new Error("OTA annulée.");
        if (attempt < TEMP_RADIO_MAX_ATTEMPTS) {
          appendLog(
            `Cible muette sur le preset temporaire (tentative ${attempt}/${TEMP_RADIO_MAX_ATTEMPTS}, ${probe.error}) : `
            + "repli du client puis renvoi de tempradio…"
          );
          setOtaStatus("Nouvelle bascule radio de la cible…");
          // Repli du local sur l'ancien preset pour que le renvoi parte là où la
          // cible écoute encore si elle n'a pas (ou pas encore) basculé.
          await restoreLocalRadioPresetAfterOta(restoreClientPreset);
          restoreClientPreset = await applyTempPreset();
          setOtaStatus("Vérification de la cible…");
        }
      }
      if (!reached) {
        throw new Error(
          `Cible injoignable sur le preset temporaire après ${TEMP_RADIO_MAX_ATTEMPTS} tentatives — `
          + "OTA annulée (preset restauré ; si la cible avait basculé, elle reviendra "
          + "à l'expiration du tempradio)."
        );
      }

      if (ui.autoTune?.checked) {
        const tempAuto = recalcAutoFromCurrentSelection("temp-radio");
        if (!tempAuto) {
          throw new Error("auto tuning indisponible après application du preset temp");
        }
        params.chunkSizeInput = tempAuto.chunkSize;
        params.ackEveryInput = tempAuto.ackEvery;
        params.noAckGapMs = tempAuto.noAckGapMs;
        params.checkpointTimeoutMs = tempAuto.checkpointTimeoutMs;
        params.statusTimeoutMs = tempAuto.statusTimeoutMs;
        params.ackSettleGapMs = tempAuto.ackSettleGapMs;
        params.radioProfile = tempAuto.profile;
      } else {
        params.radioProfile = estimateOtaRadioProfile(tempPreset.bw, tempPreset.sf, tempPreset.cr);
      }

      // Échéance (approximative : comptée depuis la dernière bascule) du preset
      // temporaire, pour prévenir si la forme finalement retenue n'y tient pas.
      params.tempRadioPreset = tempPreset;
      params.tempRadioEndsAtMs = performance.now() + (tempPreset.timeoutMins * 60000);

      updatePlanLine(true);
    }

    setOtaStatus("Démarrage du transfert OTA…");
    const result = await runOtaWithAutoTransport(params);
    appendLog("OTA staged successfully, reboot command sent.");
    appendLog(`Transport utilisé: ${result.transport === "binary_req" ? "binary req" : "text cmd"}`);
    appendLog(`Duration: ${formatDuration(result.durationSec)}`);
    appendLog(
      `Rejets chunks: total ${result.totalRejects}/${result.chunkWriteAttempts} (${result.failureRatePct.toFixed(2)}%), `
      + `send ${result.chunkWriteFailures}/${result.chunkWriteAttempts} (${result.sendFailureRatePct.toFixed(2)}%), `
      + `serveur ${result.chunkServerRejects}/${result.chunkWriteAttempts} (${result.serverRejectRatePct.toFixed(2)}%)`
    );
    otaCompleted = true;
    setProgress(100);
    setOtaStatus("OTA terminée");
    showToast("OTA terminée, reboot envoyé", "ok");
    ui.metricsLine.textContent =
      `Transport ${result.transport === "binary_req" ? "binary" : "text"} | Durée ${formatDuration(result.durationSec)} | `
      + `Rejets total ${result.totalRejects}/${result.chunkWriteAttempts} (${result.failureRatePct.toFixed(2)}%) `
      + `[send ${result.chunkWriteFailures}/${result.chunkWriteAttempts} ${result.sendFailureRatePct.toFixed(2)}%, `
      + `srv ${result.chunkServerRejects}/${result.chunkWriteAttempts} ${result.serverRejectRatePct.toFixed(2)}%]`;
  } catch (e) {
    appendLog(`OTA error: ${e.message}`);
    setOtaStatus("OTA échouée");
    showToast(`OTA échouée: ${e.message}`, "err");
    ui.metricsLine.textContent = `Erreur: ${e.message}`;
  } finally {
    ui.progressBar.classList.remove("indeterminate");
    // Reboot de nettoyage d'abord : s'il part, la cible redémarre sur son preset
    // permanent et la restauration tempradio devient inutile.
    let targetRebootedAfterAbort = false;
    if (!otaCompleted && activeTargetHex && targetReachedOnTemp && ui.rebootAfterAbort?.checked) {
      try {
        const fullKey = await client.resolveTargetFullKeyForBinary(activeTargetHex);
        targetRebootedAfterAbort = await rebootTargetAfterAbortedOta(activeTargetHex, fullKey);
      } catch (rebootErr) {
        appendLog(`Warning: reboot de nettoyage échoué (${rebootErr.message}).`);
      }
    }
    if (!otaCompleted && (otaTargetCleanup.abortAttempted || otaTargetCleanup.sessionLeftOpen) && !targetRebootedAfterAbort) {
      appendLog(
        "Attention : la cible garde une avance d'horodatage pour ce companion. Ne le redémarre pas "
        + "et ne le reconnecte pas avant quelques minutes (environ une seconde par chunk envoyé), "
        + "sinon la cible l'ignorera jusque-là. Un reboot de la cible lève ce blocage."
      );
    }
    if (restoreClientPreset && !otaCompleted && activeTargetHex && !targetRebootedAfterAbort) {
      if (targetReachedOnTemp) {
        try {
          await restoreTargetRadioPresetAfterFailedOta(activeTargetHex, restoreClientPreset);
        } catch (targetRestoreErr) {
          appendLog(
            `Warning: restauration preset cible échouée (${targetRestoreErr.message}); `
            + "elle reviendra automatiquement à son preset permanent à l'expiration du tempradio."
          );
        }
      } else {
        appendLog(
          "Cible jamais jointe sur le preset temporaire : aucune commande de restauration "
          + "envoyée (elle n'arriverait pas et risquerait de percuter une tentative ultérieure). "
          + "La cible reviendra à son preset permanent à l'expiration du tempradio."
        );
      }
    }
    if (otaTargetCleanup.sessionLeftOpen) {
      appendLog(
        "Rappel : la session OTA est restée ouverte sur la cible. Relance l'OTA avec le même fichier "
        + "pour reprendre ; sinon la cible la referme d'elle-même."
      );
    }
    // Restauration du companion. Elle part de l'enregistrement en attente (ce
    // qui a été noté AVANT chaque changement), complété par l'état local si le
    // stockage est indisponible : un changement dont la commande a expiré sans
    // réponse — le companion a pu l'appliquer quand même — est ainsi restauré
    // lui aussi. Chaque champ n'est retiré de l'enregistrement que confirmé.
    const stored = loadPendingRestore(companionKey) || {};
    const companionRestore = await restoreCompanionSettings({
      tuning: stored.tuning || restoreTuningParams || null,
      preset: normalizeRadioPreset(stored.preset) || restoreClientPreset || null,
      rxps: Boolean(stored.rxps) || restoreCompanionRxps,
    });
    if (companionRestore.confirmed.preset && ui.autoTune?.checked) {
      applyAutoOtaSettings("restore");
    }
    let pathRestored = false;
    try {
      const forcedOk = await restoreTargetContactPath();
      const snapshotOk = await restoreUnusedPathSnapshot();
      pathRestored = forcedOk && snapshotOk;
    } catch (pathErr) {
      appendLog(`Warning: restauration du chemin d'origine echouee (${pathErr.message}).`);
    }
    const confirmedRestore = { ...companionRestore.confirmed };
    if (pathRestored && pathNoteKey) confirmedRestore.paths = [pathNoteKey];
    const nothingPending = settlePendingRestore(confirmedRestore, companionKey);
    if (companionRestore.failed.length > 0 || !nothingPending) {
      appendLog("Les réglages du companion seront restaurés automatiquement à sa prochaine connexion.");
    }
    await releaseOtaWakeLock();
    otaRunning = false;
    otaCancelRequested = false;
    updateButtons();
  }
});

if (ui.autoTune) {
  ui.autoTune.addEventListener("change", () => {
    updateTuneInputsState();
    if (ui.autoTune.checked) {
      recalcAutoFromCurrentSelection("toggle");
    } else {
      appendLog("Auto tuning désactivé.");
      updatePlanLine(true);
    }
  });
}

if (ui.connectionMode) {
  ui.connectionMode.addEventListener("change", () => {
    updateConnectionModeUi();
  });
}

if (ui.useTempRadio) {
  ui.useTempRadio.addEventListener("change", () => {
    updateTempRadioInputsState();
    if (ui.useTempRadio.checked) appendLog("Preset OTA temporaire activé.");
    else appendLog("Preset OTA temporaire désactivé.");

    if (ui.autoTune?.checked) {
      recalcAutoFromCurrentSelection(ui.useTempRadio.checked ? "temp-on" : "temp-off");
    }
  });
}

updateConnectionModeUi();

for (const el of [ui.tempRadioFreq, ui.tempRadioBw, ui.tempRadioSf, ui.tempRadioCr]) {
  if (!el) continue;
  el.addEventListener("input", () => {
    if (ui.autoTune?.checked && ui.useTempRadio?.checked) {
      recalcAutoFromCurrentSelection(null);
    }
  });
}

if (ui.firmwareFile) {
  ui.firmwareFile.addEventListener("change", () => {
    onFirmwareFileSelected();
  });
}

// Panneau "Paramètres avancés" : porté ici (et non en script inline) pour que
// son état soit mémorisé avec le reste des préférences.
if (ui.advancedToggle && ui.advancedBody) {
  ui.advancedToggle.addEventListener("click", () => {
    setAdvancedOpen(!ui.advancedBody.classList.contains("open"));
    savePrefs();
  });
}
if (ui.chunkSize) {
  ui.chunkSize.addEventListener("input", () => {
    updatePlanLine(true);
  });
}
if (ui.ackEvery) {
  ui.ackEvery.addEventListener("input", () => {
    updatePlanLine(true);
  });
}
if (ui.targetKey) {
  ui.targetKey.addEventListener("input", () => {
    const manual = normalizeHex(ui.targetKey.value || "");
    if (!ui.targetSelect) {
      updateButtons();
      return;
    }
    if (!manual) {
      updateButtons();
      return;
    }
    const match = findKnownRepeaterTarget(manual);
    if (match) {
      renderTargetRepeaterSelect(match.key);
    } else {
      ui.targetSelect.value = "";
    }
    updateTargetPathLine();
    updateButtons();
  });
}

// Fermer l'onglet en pleine OTA laisse la cible avec une session armee et une
// image partielle : demander confirmation est le minimum.
window.addEventListener("beforeunload", (e) => {
  if (!otaRunning) return;
  e.preventDefault();
  e.returnValue = "";
});

// Le navigateur relache le verrou d'ecran des que la page passe en
// arriere-plan ; on le reprend au retour tant que l'OTA tourne.
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible" && otaRunning) {
    acquireOtaWakeLock();
  }
});

// Lancé dès le chargement pour que le worker ait répondu à son ping bien avant
// le premier transfert.
startTimerWorker();

loadPrefs();
attachPrefsPersistence();
// Rejoue l'affichage dependant du mode : loadPrefs a pu restaurer "tcp", dont
// le champ hote etait masque par l'appel initial a updateConnectionModeUi().
updateConnectionModeUi();

setConnectionStatus("Non connecté");
setProgress(0);
updateTargetPathLine();
resetTargetRepeaterSelect();
updateTuneInputsState();
updateTempRadioInputsState();
if (ui.autoTune?.checked) {
  recalcAutoFromCurrentSelection();
}
updatePlanLine(false);
updateButtons();

// Version affichée = celle d'app.js, le code réellement exécuté. Une page plus
// récente que son app.js signale un app.js resservi depuis le cache.
{
  const pageBuild = document.querySelector('meta[name="ota-tool-build"]')?.content || "";
  const el = document.querySelector("#toolBuild");
  if (el) {
    el.textContent = `version ${OTA_TOOL_BUILD}`;
    if (pageBuild && pageBuild !== OTA_TOOL_BUILD) {
      el.textContent += " (cache ? rechargez)";
      el.title = `Page ${pageBuild}, script ${OTA_TOOL_BUILD} : rechargez sans cache.`;
    }
  }
  appendLog(`Outil web OTA, version ${OTA_TOOL_BUILD}.`);
}
