// Parseurs et contrôles purs de l'outil web OTA (tools/web_ota_otg/app.js) :
//   - réponse STATUS / START : done/total, miss=, mb=, gz=, board=, champs
//     inconnus ignorés (un firmware plus récent ne doit pas dérouter l'outil,
//     un firmware plus ancien ne doit rien se voir exiger) ;
//   - MD5 maison comparé à celui de Node ;
//   - marqueur de carte MCOTA-BOARD dans l'image et comparaison avec board= ;
//   - reconnaissance d'une image ESP32 (application / fusionnée / bootloader) ;
//   - enregistrement de restauration en attente (localStorage).
//
// Usage: node tools/tests/web_ota_parsers_check.cjs

const assert = require("assert");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const { loadApp } = require("./web_ota_sandbox.cjs");

const app = loadApp({ fastTimers: true });
const {
  parseOtaStatus,
  parseOtaBoardId,
  targetSupportsGzip,
  isOtaSessionGoneReply,
  findImageBoardMarker,
  compareBoardIdentity,
  classifyEsp32Image,
  md5Hex,
  loraAirtimeMs,
  estimateOtaTransferSeconds,
} = app.run(`({ parseOtaStatus, parseOtaBoardId, targetSupportsGzip, isOtaSessionGoneReply,
  findImageBoardMarker, compareBoardIdentity, classifyEsp32Image, md5Hex, loraAirtimeMs,
  estimateOtaTransferSeconds })`);

// Les objets viennent d'un autre realm (vm) : on compare leur forme JSON.
const same = (actual, expected, msg) => assert.deepStrictEqual(JSON.parse(JSON.stringify(actual)), expected, msg);
const ascii = (s) => Buffer.from(s, "latin1");

// ── 1. STATUS : formes réellement émises par les firmwares ─────────────────
{
  const st = parseOtaStatus("OTA active 4096/197000 nack=miss blk=16384");
  assert.strictEqual(st.done, 4096);
  assert.strictEqual(st.total, 197000);
  assert.strictEqual(st.selectiveNack, true);
  same(st.missing, []);
  assert.ok(!st.exhaustive);

  // Cible ancienne : ni nack=, ni blk=.
  const old = parseOtaStatus("OTA active 100/2000");
  assert.strictEqual(old.done, 100);
  assert.strictEqual(old.total, 2000);
  assert.strictEqual(old.selectiveNack, false);
  same(old.missing, []);

  // Pas de session : aucun done/total exploitable.
  assert.strictEqual(parseOtaStatus("OTA idle"), null);
  assert.strictEqual(parseOtaStatus("OTA armed"), null);
  assert.strictEqual(parseOtaStatus("OTA staged, reboot now"), null);
  assert.strictEqual(parseOtaStatus(""), null);
  assert.strictEqual(parseOtaStatus(null), null);
}

// ── 2. miss= : trous listés, jetons mal formés ou vides ignorés ────────────
{
  const st = parseOtaStatus("OTA active 16384/50000 nack=miss blk=16384 miss=16384+132,17000+64");
  same(st.missing, [{ off: 16384, len: 132 }, { off: 17000, len: 64 }]);

  const odd = parseOtaStatus("OTA active 0/50000 nack=miss miss=10+0,20+5,,+7,30");
  same(odd.missing, [{ off: 20, len: 5 }], "longueur nulle et jetons incomplets ignorés");
}

// ── 3. mb= : bitmap complet, LSB d'abord, 4 bits par chiffre hexa ──────────
{
  // base 16384, emplacements de 100 octets ; '5' = 0b0101 -> emplacements 0 et 2,
  // '8' = 0b1000 -> emplacement 7.
  const st = parseOtaStatus("OTA active 16384/50000 nack=miss blk=16384 mb=16384:100:58");
  assert.strictEqual(st.exhaustive, true);
  same(st.missing, [
    { off: 16384, len: 100 },
    { off: 16584, len: 100 },
    { off: 17084, len: 100 },
  ]);

  // Emplacements contigus fusionnés, et dernier emplacement tronqué à la fin du bloc.
  const run = parseOtaStatus("OTA active 0/1000 blk=250 mb=0:100:7");
  same(run.missing, [{ off: 0, len: 250 }], "3 emplacements = 300 octets, bornés au bloc de 250");

  // mb= l'emporte sur miss= (il est exhaustif), bitmap vide = aucun trou.
  const both = parseOtaStatus("OTA active 0/1000 blk=400 miss=0+50 mb=0:100:0");
  same(both.missing, []);
  assert.strictEqual(both.exhaustive, true);
}

// ── 4. Champs inconnus ignorés, où qu'ils soient ───────────────────────────
{
  const st = parseOtaStatus("OTA active 300/900 foo=bar nack=miss future=1:2:3 blk=4096 board=heltec_v4 x");
  assert.strictEqual(st.done, 300);
  assert.strictEqual(st.total, 900);
  assert.strictEqual(st.selectiveNack, true);
  same(st.missing, []);
}

// ── 5. START : gz= et board= optionnels ────────────────────────────────────
{
  const esp = "OK - OTA ready (1280kB free, blk=16384, gz=1, nack=miss)";
  const espNoGz = "OK - OTA ready (1280kB free, blk=16384, gz=0, nack=miss)";
  const rp = "OK - OTA ready (812kB free, blk=16384, nack=miss, mb=1, vtor=10007000)";
  assert.strictEqual(targetSupportsGzip(esp), true);
  assert.strictEqual(targetSupportsGzip(espNoGz), false);
  assert.strictEqual(targetSupportsGzip(rp), true, "sans gz= : gzip natif (RP2040 historique)");
  assert.strictEqual(targetSupportsGzip("OK"), true);

  // Firmwares déjà déployés : pas de board=.
  for (const reply of [esp, espNoGz, rp, "OK", "", null, undefined]) {
    assert.strictEqual(parseOtaBoardId(reply), null, `pas de board= dans ${JSON.stringify(reply)}`);
  }
  // Champ n'importe où dans la réponse.
  assert.strictEqual(parseOtaBoardId("OK - OTA ready (64kB free, blk=4096, gz=1, nack=miss, board=heltec_v4)"), "heltec_v4");
  assert.strictEqual(parseOtaBoardId("OK - OTA ready (board=rak4631, blk=4096)"), "rak4631");
  assert.strictEqual(parseOtaBoardId("board=waveshare_rp2040_lora blk=4096"), "waveshare_rp2040_lora");
  assert.strictEqual(parseOtaBoardId("OK - OTA ready board=Xiao-S3.v2 vtor=10007000"), "Xiao-S3.v2");
  assert.strictEqual(parseOtaBoardId("OK;board=t1000-e;x=1"), "t1000-e");
  // Pas un champ board= : suffixe d'un autre nom, ou valeur vide.
  assert.strictEqual(parseOtaBoardId("OK - OTA ready (motherboard=x)"), null);
  assert.strictEqual(parseOtaBoardId("OK - OTA ready (board=, blk=4096)"), null);
}

// ── 6. Réponses « plus de session » ────────────────────────────────────────
{
  assert.ok(isOtaSessionGoneReply("OTA idle"));
  assert.ok(isOtaSessionGoneReply("OTA idle (last apply ok)"));
  assert.ok(isOtaSessionGoneReply("Err - OTA not started"));
  assert.ok(!isOtaSessionGoneReply("OTA active 10/20 nack=miss"));
  assert.ok(!isOtaSessionGoneReply("OTA armed"));
  assert.ok(!isOtaSessionGoneReply("OTA staged, reboot now"));
  assert.ok(!isOtaSessionGoneReply(""));
  assert.ok(!isOtaSessionGoneReply(null));
}

// ── 7. MD5 : identique à celui de Node sur des tailles autour des blocs ────
{
  const nodeMd5 = (buf) => crypto.createHash("md5").update(buf).digest("hex");
  let seed = 0x12345678;
  const rnd = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed >>> 24;
  };
  for (const n of [0, 1, 3, 55, 56, 57, 63, 64, 65, 119, 120, 121, 128, 1000, 4096, 65537, 300001]) {
    const buf = Buffer.alloc(n);
    for (let i = 0; i < n; i += 1) buf[i] = rnd();
    assert.strictEqual(md5Hex(new Uint8Array(buf)), nodeMd5(buf), `md5 sur ${n} octets`);
  }
  assert.strictEqual(md5Hex(new Uint8Array(ascii("abc"))), "900150983cd24fb0d6963f7d28e17f72");
  // Vue sur un tampon plus grand (cas du firmware.subarray) : seuls ses octets comptent.
  const big = Buffer.alloc(300, 0xa5);
  const view = new Uint8Array(big.buffer, big.byteOffset + 17, 200);
  assert.strictEqual(md5Hex(view), nodeMd5(Buffer.from(view)));
}

// ── 8. Marqueur de carte dans l'image ──────────────────────────────────────
{
  const image = (parts) => new Uint8Array(Buffer.concat(parts.map((p) => (typeof p === "string" ? ascii(p) : p))));
  const pad = (n, v = 0xff) => Buffer.alloc(n, v);

  assert.strictEqual(findImageBoardMarker(image([pad(5000), "MCOTA-BOARD:heltec_v4\0", pad(300)])), "heltec_v4");
  assert.strictEqual(findImageBoardMarker(image(["MCOTA-BOARD:rak4631\0"])), "rak4631", "au tout début");
  assert.strictEqual(findImageBoardMarker(image([pad(64), "MCOTA-BOARD:x\0"])), "x", "terminé sur le dernier octet");

  // Absent, ou mal formé : null (image antérieure au marqueur).
  assert.strictEqual(findImageBoardMarker(image([pad(4096)])), null);
  assert.strictEqual(findImageBoardMarker(new Uint8Array(0)), null);
  assert.strictEqual(findImageBoardMarker(null), null);
  assert.strictEqual(findImageBoardMarker(image([pad(10), "MCOTA-BOARD:heltec_v4"])), null, "pas de NUL final");
  assert.strictEqual(findImageBoardMarker(image([pad(10), "MCOTA-BOARD:\0", pad(10)])), null, "identifiant vide");
  assert.strictEqual(findImageBoardMarker(image([pad(10), "MCOTA-BOARD:a b\0"])), null, "espace = pas un identifiant");
  assert.strictEqual(findImageBoardMarker(image([pad(10), `MCOTA-BOARD:${"z".repeat(80)}\0`])), null, "trop long");
  assert.strictEqual(findImageBoardMarker(image([pad(10), "MCOTA-BOAR", pad(4), "D:x\0"])), null);

  // Une occurrence invalide (chaîne de format) ne masque pas le vrai marqueur.
  assert.strictEqual(
    findImageBoardMarker(image(["expected MCOTA-BOARD:%s got %s\n\0", pad(100), "MMCOTA-BOARD:xiao_s3\0"])),
    "xiao_s3"
  );

  // Comparaison : on ne bloque que si les deux identités sont connues.
  const img = image([pad(256), "MCOTA-BOARD:heltec_v4\0", pad(256)]);
  const bare = image([pad(512)]);
  const withBoard = (id) => `OK - OTA ready (64kB free, blk=4096, gz=1, nack=miss, board=${id})`;
  const noBoard = "OK - OTA ready (64kB free, blk=4096, gz=1, nack=miss)";
  same(compareBoardIdentity(withBoard("heltec_v4"), img), { verdict: "match", target: "heltec_v4", image: "heltec_v4" });
  same(compareBoardIdentity(withBoard("heltec_v3"), img), { verdict: "mismatch", target: "heltec_v3", image: "heltec_v4" });
  same(compareBoardIdentity(withBoard("Heltec_V4"), img), { verdict: "mismatch", target: "Heltec_V4", image: "heltec_v4" });
  same(compareBoardIdentity(noBoard, img), { verdict: "unknown", target: null, image: "heltec_v4" });
  same(compareBoardIdentity(withBoard("heltec_v4"), bare), { verdict: "unknown", target: "heltec_v4", image: null });
  same(compareBoardIdentity(noBoard, bare), { verdict: "unknown", target: null, image: null });
  same(compareBoardIdentity(withBoard("heltec_v4"), null), { verdict: "unknown", target: "heltec_v4", image: null });
}

// ── 9. Image ESP32 : application, fusionnée, bootloader ────────────────────
{
  const appImage = () => {
    const b = Buffer.alloc(0x9000, 0x00);
    b[0] = 0xe9;
    b[1] = 5; // segments
    b.writeUInt32LE(0xabcd5432, 0x20); // esp_app_desc_t
    return b;
  };
  same(classifyEsp32Image(new Uint8Array(appImage())), { kind: "esp32-app" });

  // Fusionnée ESP32-S3/C3 : bootloader à 0x0, table de partitions à 0x8000.
  const mergedS3 = Buffer.alloc(0x20000, 0xff);
  mergedS3[0] = 0xe9;
  mergedS3[1] = 3;
  mergedS3[0x8000] = 0xaa;
  mergedS3[0x8001] = 0x50;
  appImage().copy(mergedS3, 0x10000);
  same(classifyEsp32Image(new Uint8Array(mergedS3)), { kind: "esp32-merged" });

  // Fusionnée ESP32 classique : 0xFF jusqu'à 0x1000, puis le bootloader.
  const mergedClassic = Buffer.alloc(0x20000, 0xff);
  mergedClassic[0x1000] = 0xe9;
  mergedClassic[0x8000] = 0xaa;
  mergedClassic[0x8001] = 0x50;
  same(classifyEsp32Image(new Uint8Array(mergedClassic)), { kind: "esp32-merged" });

  // Bootloader seul : 0xE9 sans descripteur d'application.
  const boot = Buffer.alloc(0x5000, 0x00);
  boot[0] = 0xe9;
  boot[1] = 3;
  same(classifyEsp32Image(new Uint8Array(boot)), { kind: "esp32-not-app" });

  // Une application dont les données contiennent AA 50 à 0x8000 reste une application.
  const appWithNoise = appImage();
  appWithNoise[0x8000] = 0xaa;
  appWithNoise[0x8001] = 0x50;
  same(classifyEsp32Image(new Uint8Array(appWithNoise)), { kind: "esp32-app" });

  // Autres familles : pas concernées par ce contrôle.
  const arm = Buffer.alloc(0x9000, 0x00);
  arm.writeUInt32LE(0x20040000, 0);
  arm.writeUInt32LE(0x00026a01, 4);
  same(classifyEsp32Image(new Uint8Array(arm)), { kind: "other" });
  same(classifyEsp32Image(new Uint8Array(8)), { kind: "other" });
  same(classifyEsp32Image(null), { kind: "other" });
}

// ── 10. Estimation de durée (garde-fous tempradio / preset lent) ───────────
{
  const fast = { freq: 869.525, bw: 250, sf: 5, cr: 5 };
  const sf6 = { freq: 869.525, bw: 250, sf: 6, cr: 5 };
  const slow = { freq: 869.525, bw: 62.5, sf: 8, cr: 8 };
  // Relevé terrain du README : ~48 ms par paquet à SF5/BW250, chunk 132.
  const air = loraAirtimeMs(150, 250, 5, 5);
  assert.ok(air > 30 && air < 55, `airtime SF5/BW250 hors plage : ${air}`);
  const tFast = estimateOtaTransferSeconds(197000, 132, fast);
  assert.ok(tFast > 80 && tFast < 200, `197 ko à SF5/BW250 : ${tFast}s (relevé ~105 s)`);
  const tSf6 = estimateOtaTransferSeconds(197000, 132, sf6);
  assert.ok(tSf6 > tFast, "SF6 est plus lent que SF5 à volume égal");
  const tSlow = estimateOtaTransferSeconds(197000, 69, slow);
  assert.ok(tSlow > 20 * tFast, `preset lent : ${tSlow}s`);
  assert.strictEqual(estimateOtaTransferSeconds(0, 132, fast), null);
  assert.strictEqual(estimateOtaTransferSeconds(1000, 132, { bw: 250, sf: 99, cr: 5 }), null);
}

// ── 11. Enregistrement de restauration en attente ──────────────────────────
(async () => {
  const V1 = "meshcore-web-ota.pending-restore.v1";
  const V2 = "meshcore-web-ota.pending-restore.v2";
  const ls = app.localStorage;
  const {
    loadPendingRestore, notePendingRestore, settlePendingRestore, savePendingRestore,
    recoverPendingCompanionRestore,
  } = app.run(`({ loadPendingRestore, notePendingRestore, settlePendingRestore, savePendingRestore,
    recoverPendingCompanionRestore })`);
  app.captureLog();
  app.run("showToast = () => {}");

  const KEY_A = "aa".repeat(32);
  const KEY_B = "bb".repeat(32);
  const TARGET = "0c".repeat(32);
  const std = { freq: 869.618, bw: 62.5, sf: 8, cr: 8 };
  const temp = { freq: 869.525, bw: 250, sf: 6, cr: 5 };
  const stored = () => JSON.parse(ls.getItem(V2) || "null");

  // a. Une valeur d'origine déjà notée n'est jamais écrasée.
  notePendingRestore({ preset: std }, KEY_A);
  notePendingRestore({ preset: temp, tuning: { rx_delay_base: 0, airtime_factor: 1 } }, KEY_A);
  notePendingRestore({ tuning: { rx_delay_base: 0, airtime_factor: 0 }, rxps: true }, KEY_A);
  same(loadPendingRestore(KEY_A).preset, std, "le preset temporaire n'a pas remplacé l'original");
  same(loadPendingRestore(KEY_A).tuning, { rx_delay_base: 0, airtime_factor: 1 });
  assert.strictEqual(loadPendingRestore(KEY_A).rxps, true);

  // b. Un enregistrement par companion.
  notePendingRestore({ preset: temp }, KEY_B);
  same(loadPendingRestore(KEY_A).preset, std);
  same(loadPendingRestore(KEY_B).preset, temp);
  assert.strictEqual(loadPendingRestore("cc".repeat(32)), null);
  assert.strictEqual(loadPendingRestore(""), null, "sans identité de companion : rien");

  // c. Chemin d'origine du contact, par cible, lui non plus jamais écrasé.
  notePendingRestore({ paths: { [TARGET]: { prevLen: 2, prevPath: "3a00" } } }, KEY_A);
  notePendingRestore({ paths: { [TARGET]: { prevLen: 0, prevPath: "" } } }, KEY_A);
  same(loadPendingRestore(KEY_A).paths, { [TARGET]: { prevLen: 2, prevPath: "3a00" } });

  // d. Seul ce qui est confirmé est retiré.
  assert.strictEqual(settlePendingRestore({ tuning: true, rxps: true }, KEY_A), false);
  const afterPartial = loadPendingRestore(KEY_A);
  same(afterPartial.preset, std, "preset non confirmé : conservé");
  assert.ok(!afterPartial.tuning && !afterPartial.rxps);
  assert.strictEqual(settlePendingRestore({ preset: true }, KEY_A), false, "le chemin reste à restaurer");
  assert.strictEqual(settlePendingRestore({ paths: [TARGET] }, KEY_A), true);
  assert.strictEqual(loadPendingRestore(KEY_A), null);
  assert.ok(stored()[KEY_B], "l'autre companion n'est pas touché");
  savePendingRestore(null, KEY_B);
  assert.strictEqual(ls.getItem(V2), null, "table vide : clé supprimée");

  // e. Ancien format (un seul emplacement) : lu, puis migré à la première écriture.
  ls.setItem(V1, JSON.stringify({ companionKey: KEY_A, preset: std, rxps: true, savedAt: 1 }));
  same(loadPendingRestore(KEY_A).preset, std);
  assert.strictEqual(loadPendingRestore(KEY_B), null, "l'ancien emplacement appartient à un autre companion");
  notePendingRestore({ preset: temp }, KEY_B);
  assert.ok(ls.getItem(V1), "écrire pour B ne détruit pas l'ancien enregistrement de A");
  notePendingRestore({ tuning: { rx_delay_base: 0, airtime_factor: 1 } }, KEY_A);
  assert.strictEqual(ls.getItem(V1), null, "migré");
  same(loadPendingRestore(KEY_A).preset, std);
  assert.strictEqual(loadPendingRestore(KEY_A).rxps, true);
  same(loadPendingRestore(KEY_A).tuning, { rx_delay_base: 0, airtime_factor: 1 });
  savePendingRestore(null, KEY_B);

  // f. Stockage illisible : pas d'exception.
  ls.setItem(V2, "{pas du json");
  assert.strictEqual(loadPendingRestore(KEY_A), null);
  ls.removeItem(V2);

  // g. Restauration à la connexion : effacé seulement si le companion confirme.
  notePendingRestore({ preset: std, tuning: { rx_delay_base: 0, airtime_factor: 1 }, rxps: true }, KEY_A);
  const calls = [];
  const fake = {
    connected: true,
    radioFails: true,
    async setLocalRadioParams(freq, bw, sf, cr) {
      calls.push(`radio ${freq},${bw},${sf},${cr}`);
      // setLocalRadioParams expire : la commande a peut-être été appliquée, rien ne le confirme.
      if (this.radioFails) throw new Error("timeout waiting events: ok,error");
      return { ok: true };
    },
    async setTuningParams(rx, af) { calls.push(`tuning ${rx},${af}`); return { ok: true }; },
    async setCustomVar(name, value) { calls.push(`var ${name}=${value}`); return { ok: false, error: "set rxps error (code=2)" }; },
  };
  app.set("client", fake);
  assert.strictEqual(await recoverPendingCompanionRestore({ public_key: KEY_A }), false);
  same(calls, ["tuning 0,1", "radio 869.618,62.5,8,8", "var rxps=1"]);
  const kept = loadPendingRestore(KEY_A);
  same(kept.preset, std, "preset non confirmé (timeout) : conservé");
  assert.strictEqual(kept.rxps, true, "RXPS refusé : conservé");
  assert.ok(!kept.tuning, "airtime factor confirmé : retiré");

  // Un autre companion branché entre-temps ne déclenche rien et n'efface rien.
  calls.length = 0;
  assert.strictEqual(await recoverPendingCompanionRestore({ public_key: KEY_B }), true);
  same(calls, []);
  assert.ok(loadPendingRestore(KEY_A));

  fake.radioFails = false;
  fake.setCustomVar = async (name, value) => { calls.push(`var ${name}=${value}`); return { ok: true }; };
  assert.strictEqual(await recoverPendingCompanionRestore({ public_key: KEY_A }), true);
  same(calls, ["radio 869.618,62.5,8,8", "var rxps=1"]);
  assert.strictEqual(loadPendingRestore(KEY_A), null);
  assert.strictEqual(ls.getItem(V2), null);

  // ── Marqueur de carte à travers les formats d'entrée ───────────────────────
  // Le marqueur est cherché dans la forme brute : il doit survivre à chaque
  // conversion (UF2 RP2040, Intel HEX et zip DFU nRF52), y compris à cheval sur
  // deux blocs UF2 / deux enregistrements HEX.
  {
    const formats = loadApp({ fastTimers: true, globals: { DecompressionStream, Response, ReadableStream } });
    formats.captureLog();
    // Les convertisseurs exigent un Uint8Array de LEUR realm (instanceof).
    const bytes = formats.run("(b) => new Uint8Array(b)");
    const { convertUf2ToBin, convertIntelHexToBin, extractDfuZipImage, find } = formats.run(
      "({ convertUf2ToBin, convertIntelHexToBin, extractDfuZipImage, find: findImageBoardMarker })"
    );

    // UF2 RP2040 synthétique : blocs de 256 octets à partir de 0x10000000, le
    // marqueur à cheval sur les blocs 1 et 2.
    const raw = Buffer.alloc(1024, 0x5a);
    Buffer.from("MCOTA-BOARD:waveshare_rp2040_lora\0", "latin1").copy(raw, 500);
    const uf2 = Buffer.alloc(4 * 512);
    for (let b = 0; b < 4; b += 1) {
      const o = b * 512;
      uf2.writeUInt32LE(0x0a324655, o);
      uf2.writeUInt32LE(0x9e5d5157, o + 4);
      uf2.writeUInt32LE(0x2000, o + 8);
      uf2.writeUInt32LE(0x10000000 + b * 256, o + 12);
      uf2.writeUInt32LE(256, o + 16);
      uf2.writeUInt32LE(b, o + 20);
      uf2.writeUInt32LE(4, o + 24);
      uf2.writeUInt32LE(0xe48bff56, o + 28);
      raw.copy(uf2, o + 32, b * 256, b * 256 + 256);
      uf2.writeUInt32LE(0x0ab16f30, o + 508);
    }
    assert.strictEqual(find(convertUf2ToBin(bytes(uf2))), "waveshare_rp2040_lora", "UF2 synthétique");

    // Intel HEX nRF52 synthétique : enregistrements de 16 octets à 0x26000.
    const hexImg = Buffer.alloc(256, 0x5a);
    Buffer.from("MCOTA-BOARD:rak3401\0", "latin1").copy(hexImg, 27);
    const rec = (addr, type, data) => {
      const body = Buffer.concat([Buffer.from([data.length, (addr >> 8) & 0xff, addr & 0xff, type]), data]);
      const sum = (-body.reduce((a, v) => a + v, 0)) & 0xff;
      return `:${Buffer.concat([body, Buffer.from([sum])]).toString("hex").toUpperCase()}`;
    };
    const lines = [rec(0, 4, Buffer.from([0x00, 0x02]))];
    for (let o = 0; o < hexImg.length; o += 16) lines.push(rec(0x6000 + o, 0, hexImg.subarray(o, o + 16)));
    lines.push(rec(0, 1, Buffer.alloc(0)));
    assert.strictEqual(find(convertIntelHexToBin(bytes(Buffer.from(lines.join("\r\n"), "latin1")))), "rak3401", "HEX synthétique");

    // Artefacts réels, quand les builds sont là (pio run -e <env>) : c'est la
    // preuve de bout en bout, firmware compilé → conversion de l'outil → marqueur.
    const build = path.join(__dirname, "..", "..", ".pio", "build");
    const real = [
      ["heltec_v4_repeater_lora_ota/firmware.bin", (b) => b, "heltec_v4"],
      ["waveshare_rp2040_lora_repeater/firmware.uf2", convertUf2ToBin, "waveshare_rp2040_lora"],
      ["RAK_3401_repeater_lora_ota/firmware.hex", convertIntelHexToBin, "rak3401"],
      ["RAK_3401_repeater_lora_ota/firmware.zip", extractDfuZipImage, "rak3401"],
      ["Heltec_v3_repeater/firmware.bin", (b) => b, null],   // sans OTA LoRa : pas de marqueur
    ];
    for (const [rel, convert, want] of real) {
      const file = path.join(build, rel);
      if (!fs.existsSync(file)) {
        console.log(`  (artefact absent, non vérifié : ${rel})`);
        continue;
      }
      const bin = await convert(bytes(fs.readFileSync(file)));
      assert.strictEqual(find(bin), want, rel);
      console.log(`  ${rel} → ${bin.length} octets, marqueur ${want ? `« ${want} »` : "absent (attendu)"}`);
    }
  }

  console.log("web_ota_otg parsers / md5 / board marker / pending restore: OK");
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
