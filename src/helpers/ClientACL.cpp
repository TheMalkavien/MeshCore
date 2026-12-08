#include "ClientACL.h"

static File openWrite(FILESYSTEM* _fs, const char* filename) {
  #if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
    _fs->remove(filename);
    return _fs->open(filename, FILE_O_WRITE);
  #elif defined(RP2040_PLATFORM)
    return _fs->open(filename, "w");
  #else
    return _fs->open(filename, "w", true);
  #endif
}

void ClientACL::load(FILESYSTEM* fs, const mesh::LocalIdentity& self_id) {
  _fs = fs;
  num_clients = 0;
  if (_fs->exists("/s_contacts")) {
  #if defined(RP2040_PLATFORM)
    File file = _fs->open("/s_contacts", "r");
  #else
    File file = _fs->open("/s_contacts");
  #endif
    if (file) {
      bool full = false;
      while (!full) {
        ClientInfo c;
        uint8_t pub_key[32];
        uint8_t unused[2];

        memset(&c, 0, sizeof(c));

        bool success = (file.read(pub_key, 32) == 32);
        success = success && (file.read((uint8_t *) &c.permissions, 1) == 1);
        success = success && (file.read((uint8_t *) &c.extra.room.sync_since, 4) == 4);
        success = success && (file.read(unused, 2) == 2);
        success = success && (file.read((uint8_t *)&c.out_path_len, 1) == 1);
        success = success && (file.read(c.out_path, 64) == 64);
        success = success && (file.read(c.shared_secret, PUB_KEY_SIZE) == PUB_KEY_SIZE); // will be recalculated below

        if (!success) break; // EOF

        c.id = mesh::Identity(pub_key);
        self_id.calcSharedSecret(c.shared_secret, pub_key);  // recalculate shared secrets in case our private key changed
        if (num_clients < MAX_CLIENTS) {
          clients[num_clients++] = c;
        } else {
          full = true;
        }
      }
      file.close();
    }
  }
}

void ClientACL::save(FILESYSTEM* fs, bool (*filter)(ClientInfo*)) {
  _fs = fs;
  File file = openWrite(_fs, "/s_contacts");
  if (file) {
    uint8_t unused[2];
    memset(unused, 0, sizeof(unused));

    for (int i = 0; i < num_clients; i++) {
      auto c = &clients[i];
      if (c->permissions == 0 || c->shared_login || (filter && !filter(c))) continue;    // skip deleted/transient entries, or by filter function

      bool success = (file.write(c->id.pub_key, 32) == 32);
      success = success && (file.write((uint8_t *) &c->permissions, 1) == 1);
      success = success && (file.write((uint8_t *) &c->extra.room.sync_since, 4) == 4);
      success = success && (file.write(unused, 2) == 2);
      success = success && (file.write((uint8_t *)&c->out_path_len, 1) == 1);
      success = success && (file.write(c->out_path, 64) == 64);
      success = success && (file.write(c->shared_secret, PUB_KEY_SIZE) == PUB_KEY_SIZE);

      if (!success) break; // write failed
    }
    file.close();
  }
}

/* ------------------------- Anti-replay floors -------------------------
 * last_timestamp / last_req_timestamp are transient: after a reboot they are 0
 * again, so every packet an admin ever sent (login, CLI text, binary request)
 * becomes acceptable once more. A recorded firmware-update session could then be
 * replayed to put an older image back. To prevent that it is enough to refuse
 * the login and the START of the recorded session: without a START the board
 * controllers refuse BEGIN, and the rest with it. So the timestamp of the
 * command that opens a session is written here for its owner, and read back
 * after the ACL is loaded.
 *
 * Why the START and not the latest timestamp seen: a client hands out one
 * timestamp per packet, so during a transfer its counter runs far ahead of real
 * time. A floor taken at the end would lock that client out, should it restart,
 * until its real clock caught up. The START is sent before the counter runs away.
 *
 * Deliberately NOT part of "/s_contacts": that format is shared with older and
 * upstream firmware and must stay readable both ways. A firmware that does not
 * know this file ignores it; a missing, short or foreign file changes nothing.
 *
 * Layout: 4 byte header {'R','F',version=1,0}, then at most MAX_CLIENTS records
 *   {pub_key:32}{floor:u32}   - floor is by THEIR clock, like last_timestamp.
 */
#define REPLAY_FLOORS_FILE   "/s_replay"
#define REPLAY_FLOOR_REC_SIZE  (PUB_KEY_SIZE + 4)

static const uint8_t REPLAY_FLOORS_MAGIC[4] = { 'R', 'F', 1, 0 };

static File openReplayFloorsForRead(FILESYSTEM* _fs) {
#if defined(RP2040_PLATFORM)
  return _fs->open(REPLAY_FLOORS_FILE, "r");
#else
  return _fs->open(REPLAY_FLOORS_FILE);
#endif
}

// Records 'timestamp' as the floor of 'client': one record per client, replaced
// in place, never lowered. Records of keys that are no longer saved admins are
// dropped on the way, so the file cannot grow past the ACL.
bool ClientACL::saveReplayFloor(FILESYSTEM* fs, const ClientInfo* client, uint32_t timestamp) {
  _fs = fs;
  if (client == NULL || timestamp == 0) return false;

  // Heap rather than stack: this runs deep inside the packet handlers.
  uint8_t* recs = (uint8_t *) malloc(MAX_CLIENTS * REPLAY_FLOOR_REC_SIZE);
  if (recs == NULL) return false;   // nothing written, nothing lost
  int n = 0;
  bool known = false;

  if (_fs->exists(REPLAY_FLOORS_FILE)) {
    File file = openReplayFloorsForRead(_fs);
    if (file) {
      uint8_t magic[4];
      if (file.read(magic, 4) == 4 && memcmp(magic, REPLAY_FLOORS_MAGIC, 4) == 0) {
        while (n < MAX_CLIENTS) {
          uint8_t* rec = &recs[n * REPLAY_FLOOR_REC_SIZE];
          if (file.read(rec, REPLAY_FLOOR_REC_SIZE) != REPLAY_FLOOR_REC_SIZE) break;   // EOF or cut short

          ClientInfo* c = getClient(rec, PUB_KEY_SIZE);
          if (c == NULL || !c->isAdmin() || c->shared_login) continue;   // stale: drop
          if (c == client) {
            if (known) continue;   // duplicate (damaged file): keep the first only
            known = true;
            uint32_t floor;
            memcpy(&floor, &rec[PUB_KEY_SIZE], 4);
            if (timestamp <= floor) {   // never lower a floor; and no flash write for nothing
              file.close();
              free(recs);
              return true;
            }
            memcpy(&rec[PUB_KEY_SIZE], &timestamp, 4);
          }
          n++;
        }
      }
      file.close();
    }
  }

  if (!known) {
    if (n >= MAX_CLIENTS) {   // cannot happen with one record per ACL entry
      free(recs);
      return false;
    }
    uint8_t* rec = &recs[n * REPLAY_FLOOR_REC_SIZE];
    memcpy(rec, client->id.pub_key, PUB_KEY_SIZE);
    memcpy(&rec[PUB_KEY_SIZE], &timestamp, 4);
    n++;
  }

  bool success = false;
  File file = openWrite(_fs, REPLAY_FLOORS_FILE);
  if (file) {
    success = (file.write(REPLAY_FLOORS_MAGIC, 4) == 4);
    size_t len = (size_t) n * REPLAY_FLOOR_REC_SIZE;
    success = success && (file.write(recs, len) == len);
    file.close();
  }
  free(recs);
  return success;
}

void ClientACL::loadReplayFloors(FILESYSTEM* fs) {
  _fs = fs;
  if (!_fs->exists(REPLAY_FLOORS_FILE)) return;
  File file = openReplayFloorsForRead(_fs);
  if (!file) return;

  uint8_t magic[4];
  if (file.read(magic, 4) == 4 && memcmp(magic, REPLAY_FLOORS_MAGIC, 4) == 0) {
    // Bounded: a damaged file cannot keep the boot here.
    for (int n = 0; n < MAX_CLIENTS; n++) {
      uint8_t pub_key[PUB_KEY_SIZE];
      uint32_t floor;
      if (file.read(pub_key, PUB_KEY_SIZE) != PUB_KEY_SIZE) break;   // EOF, or a record cut short by a failed write
      if (file.read((uint8_t *) &floor, 4) != 4) break;

      ClientInfo* c = getClient(pub_key, PUB_KEY_SIZE);
      if (c == NULL) continue;   // no longer in the ACL
      // Only ever raise. With both counters at the START timestamp, the recorded
      // START itself is refused whichever way it was sent: a request needs '>',
      // CLI text accepts '==' but only as a retry it does not execute again; and
      // the login that preceded it is older, which login rejects ('<=').
      if (floor > c->last_timestamp) c->last_timestamp = floor;
      if (floor > c->last_req_timestamp) c->last_req_timestamp = floor;
    }
  }
  file.close();
}

bool ClientACL::clear() {
  if (!_fs) return false; // no filesystem, nothing to clear
  if (_fs->exists("/s_contacts")) {
    _fs->remove("/s_contacts");
  }
  memset(clients, 0, sizeof(clients));
  num_clients = 0;
  return true;
}

ClientInfo* ClientACL::getClient(const uint8_t* pubkey, int key_len) {
  for (int i = 0; i < num_clients; i++) {
    if (memcmp(pubkey, clients[i].id.pub_key, key_len) == 0) return &clients[i];  // already known
  }
  return NULL;  // not found
}

ClientInfo* ClientACL::putClient(const mesh::Identity& id, uint8_t init_perms, bool shared_login) {
  uint32_t min_time = 0xFFFFFFFF, min_unsaved_time = 0xFFFFFFFF;
  ClientInfo* oldest = NULL;
  ClientInfo* oldest_unsaved = NULL;
  for (int i = 0; i < num_clients; i++) {
    if (id.matches(clients[i].id)) return &clients[i];  // already known
    if (clients[i].isAdmin()) continue;
    if ((clients[i].permissions == 0 || clients[i].shared_login) && clients[i].last_activity < min_unsaved_time) {
      oldest_unsaved = &clients[i];
      min_unsaved_time = oldest_unsaved->last_activity;
    }
    if (clients[i].last_activity < min_time) {
      oldest = &clients[i];
      min_time = oldest->last_activity;
    }
  }

  ClientInfo* c;
  if (num_clients < MAX_CLIENTS) {
    c = &clients[num_clients++];
  } else {
    c = oldest_unsaved ? oldest_unsaved : (shared_login ? NULL : oldest);  // evict unsaved entries first, shared logins never evict saved ones
    if (c == NULL) return NULL; // every entry is an admin (or saved), so don't evict
  }
  memset(c, 0, sizeof(*c));
  c->permissions = init_perms;
  c->shared_login = shared_login;
  c->id = id;
  c->out_path_len = OUT_PATH_UNKNOWN;
  return c;
}

bool ClientACL::applyPermissions(const mesh::LocalIdentity& self_id, const uint8_t* pubkey, int key_len, uint8_t perms) {
  ClientInfo* c;
  if ((perms & PERM_ACL_ROLE_MASK) == PERM_ACL_GUEST) {  // guest role is not persisted in contacts
    if (key_len < 1) return false;   // an empty prefix would match (and delete) the first entry
    c = getClient(pubkey, key_len);
    if (c == NULL) return false;   // partial pubkey not found

    num_clients--;   // delete from contacts[]
    int i = c - clients;
    while (i < num_clients) {
      clients[i] = clients[i + 1];
      i++;
    }
  } else {
    if (key_len < PUB_KEY_SIZE) return false;   // need complete pubkey when adding/modifying

    mesh::Identity id(pubkey);
    c = putClient(id, 0);
    if (c == NULL) return false; // couldn't put client

    c->permissions = perms;  // update their permissions
    c->shared_login = false;
    self_id.calcSharedSecret(c->shared_secret, pubkey);
  }
  return true;
}
