export const SECRET_KEYS = ["accessKey", "secretKey", "encryptionKey"];
export const SECRET_STORAGE_KEYS = {
  accessKey: "tcs_aws_accesskey",
  secretKey: "tcs_aws_secretkey",
  encryptionKey: "tcs_encryptionkey",
};
export const DEFAULT_KDF_ITERS = 250000;
export class VaultError extends Error {
  constructor(code, message, cause) {
    super(message);
    this.name = "VaultError";
    this.code = code;
    if (cause) this.cause = cause;
  }
}

export class SecretVault {
  constructor(logger) {
    this.logger = logger || { log: () => {} };
    this.db = null;
    this.initialized = false;
    this.available = true;
    this.locked = false;
    this.health = localStorage.getItem("tcs_vault_health") || "ok";
    this.dek = null;
    this.secretKeys = SECRET_KEYS;
    this.pendingMigration = null;
  }

  getPersistenceMode() {
    const mode = localStorage.getItem("tcs_secret_persistence");
    return mode === "device+passphrase" ? "device+passphrase" : "session";
  }

  setPersistenceMode(mode) {
    const normalized = mode === "device+passphrase" ? "device+passphrase" : "session";
    this.mode = normalized;
    localStorage.setItem("tcs_secret_persistence", normalized);
  }

  async init() {
    if (this.initialized) return;
    try {
      this.db = await this.openDB();
      this.available = true;
    } catch (error) {
      this.available = false;
      this.setPersistenceMode("session");
      this.logger.log(
        "warning",
        "Secure storage unavailable; falling back to session-only mode.",
        error?.message,
      );
    }
    this.initialized = true;
    if (localStorage.getItem("tcs_vault_pending_migration")) {
      // best-effort cleanup: if a migration marker is stuck, leave data intact but clear marker
      this.logger.log(
        "warning",
        "Pending vault migration marker found; clearing for safety.",
      );
      localStorage.removeItem("tcs_vault_pending_migration");
    }

    const rawMode = localStorage.getItem("tcs_secret_persistence");
    if (rawMode === "device") {
      this.logger.log(
        "warning",
        "Legacy auto-unlock mode removed; clearing stored secrets and reverting to session-only.",
      );
      try {
        await this.clearSecrets();
      } catch (error) {
        this.logger.log("warning", "Failed to clear legacy vault data", error);
      }
      this.setPersistenceMode("session");
      this.locked = false;
    }

    this.mode = this.getPersistenceMode();
  }

  async openDB() {
    return await new Promise((resolve, reject) => {
      const request = indexedDB.open("tcs_secure_vault", 1);
      request.onupgradeneeded = (event) => {
        const db = event.target.result;
        if (!db.objectStoreNames.contains("keys")) {
          db.createObjectStore("keys", { keyPath: "id" });
        }
        if (!db.objectStoreNames.contains("records")) {
          db.createObjectStore("records", { keyPath: "k" });
        }
        if (!db.objectStoreNames.contains("meta")) {
          db.createObjectStore("meta", { keyPath: "id" });
        }
      };
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
      request.onblocked = () => reject(new Error("Vault DB blocked"));
    });
  }

  async _get(storeName, key) {
    return await new Promise((resolve, reject) => {
      const tx = this.db.transaction([storeName], "readonly");
      const store = tx.objectStore(storeName);
      const req = store.get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => reject(req.error);
    });
  }

  async _put(storeName, value) {
    return await new Promise((resolve, reject) => {
      const tx = this.db.transaction([storeName], "readwrite");
      const store = tx.objectStore(storeName);
      store.put(value);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  }

  async _delete(storeName, key) {
    return await new Promise((resolve, reject) => {
      const tx = this.db.transaction([storeName], "readwrite");
      const store = tx.objectStore(storeName);
      store.delete(key);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  }

  async _clear(storeName) {
    return await new Promise((resolve, reject) => {
      const tx = this.db.transaction([storeName], "readwrite");
      const store = tx.objectStore(storeName);
      store.clear();
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
  }

  _getSessionKey(key) {
    return SECRET_STORAGE_KEYS[key];
  }

  _setPresence(key, present) {
    const marker = `tcs_secret_present_${key}`;
    if (present) {
      localStorage.setItem(marker, "1");
    } else {
      localStorage.removeItem(marker);
    }
  }

  hasSecretSync(key) {
    const mode = this.getPersistenceMode();
    if (mode === "session") {
      const storageKey = this._getSessionKey(key);
      try {
        return (
          typeof sessionStorage !== "undefined" &&
          sessionStorage.getItem(storageKey) !== null
        );
      } catch (e) {
        return false;
      }
    }
    return localStorage.getItem(`tcs_secret_present_${key}`) === "1";
  }

  async deriveKEK(passphrase, salt, iters = DEFAULT_KDF_ITERS) {
    const enc = new TextEncoder();
    const baseKey = await crypto.subtle.importKey(
      "raw",
      enc.encode(passphrase),
      { name: "PBKDF2" },
      false,
      ["deriveKey"],
    );
    return await crypto.subtle.deriveKey(
      {
        name: "PBKDF2",
        salt,
        iterations: iters,
        hash: "SHA-256",
      },
      baseKey,
      { name: "AES-GCM", length: 256 },
      false,
      ["encrypt", "decrypt"],
    );
  }

  async generateDEK() {
    return await crypto.subtle.generateKey(
      { name: "AES-GCM", length: 256 },
      true,
      ["encrypt", "decrypt"],
    );
  }

  async encryptStringWithKey(plain, key) {
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const enc = new TextEncoder();
    const ct = await crypto.subtle.encrypt(
      { name: "AES-GCM", iv },
      key,
      enc.encode(plain),
    );
    return { iv, ct };
  }

  async decryptToStringWithKey(payload, key) {
    const { iv, ct } = payload;
    const dec = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, key, ct);
    return new TextDecoder().decode(dec);
  }

  async getWrappedDEKMeta() {
    const wrapped = await this._get("meta", "wrappedDEK");
    const salt = await this._get("meta", "pinSalt");
    const iters = await this._get("meta", "kdfIters");
    return {
      wrapped: wrapped?.value || null,
      salt: salt?.value || null,
      iters: iters?.value || DEFAULT_KDF_ITERS,
    };
  }

  async setWrappedDEKMeta(wrapped, salt, iters) {
    await this._put("meta", { id: "wrappedDEK", value: wrapped });
    await this._put("meta", { id: "pinSalt", value: salt });
    await this._put("meta", { id: "kdfIters", value: iters });
    await this._put("meta", { id: "tcs_vault_version", value: "1" });
  }

  async unlockWithPassphrase(passphrase) {
    const now = Date.now();
    const lockedUntil = parseInt(
      localStorage.getItem("tcs_vault_locked_until") || "0",
      10,
    );
    if (lockedUntil && now < lockedUntil) {
      throw new VaultError("LOCKED", "Vault temporarily locked");
    }
    // Reset failure counter once lockout period has expired or if no active lockout exists
    // This prevents stale failure counters from causing immediate lockouts
    if (!lockedUntil || now >= lockedUntil) {
      localStorage.removeItem("tcs_vault_locked_until");
      localStorage.removeItem("tcs_vault_unlock_failures");
    }

    const { wrapped, salt, iters } = await this.getWrappedDEKMeta();
    if (!wrapped || !salt) {
      this.health = "corrupted";
      throw new VaultError("CORRUPTED", "Vault metadata missing");
    }

    try {
      const kek = await this.deriveKEK(
        passphrase,
        salt,
        iters || DEFAULT_KDF_ITERS,
      );
      const rawDek = await crypto.subtle.decrypt(
        { name: "AES-GCM", iv: wrapped.iv },
        kek,
        wrapped.ct,
      );
      this.dek = await crypto.subtle.importKey(
        "raw",
        rawDek,
        { name: "AES-GCM" },
        false,
        ["encrypt", "decrypt"],
      );
      if ((iters || DEFAULT_KDF_ITERS) < DEFAULT_KDF_ITERS) {
        const upgradedSalt = crypto.getRandomValues(new Uint8Array(16));
        const upgradedIv = crypto.getRandomValues(new Uint8Array(12));
        const upgradedKek = await this.deriveKEK(
          passphrase,
          upgradedSalt,
          DEFAULT_KDF_ITERS,
        );
        const upgradedCt = await crypto.subtle.encrypt(
          { name: "AES-GCM", iv: upgradedIv },
          upgradedKek,
          rawDek,
        );
        await this.setWrappedDEKMeta(
          { iv: upgradedIv, ct: upgradedCt },
          upgradedSalt,
          DEFAULT_KDF_ITERS,
        );
      }
      this.locked = false;
      localStorage.removeItem("tcs_vault_locked_until");
      localStorage.removeItem("tcs_vault_unlock_failures");
      await this.hydrateSessionSecrets();
    } catch (error) {
      const failures =
        parseInt(
          localStorage.getItem("tcs_vault_unlock_failures") || "0",
          10,
        ) + 1;
      localStorage.setItem("tcs_vault_unlock_failures", failures.toString());
      if (failures >= 5) {
        const backoffMinutes = Math.min(Math.pow(2, failures - 5), 60);
        const until = Date.now() + backoffMinutes * 60 * 1000;
        localStorage.setItem("tcs_vault_locked_until", until.toString());
        throw new VaultError(
          "LOCKED",
          "Vault locked after repeated failures",
          error,
        );
      }
      throw new VaultError("BAD_PASSPHRASE", "Incorrect passphrase", error);
    }
  }

  getLockoutInfo() {
    const now = Date.now();
    const lockedUntilRaw = parseInt(
      localStorage.getItem("tcs_vault_locked_until") || "0",
      10,
    );
    const failuresRaw = parseInt(
      localStorage.getItem("tcs_vault_unlock_failures") || "0",
      10,
    );
    const lockedUntil =
      Number.isFinite(lockedUntilRaw) && lockedUntilRaw > 0
        ? lockedUntilRaw
        : null;
    const failures = Number.isFinite(failuresRaw) ? failuresRaw : 0;
    const remainingMs =
      lockedUntil && now < lockedUntil ? lockedUntil - now : 0;
    return {
      failures,
      lockedUntil,
      remainingMs,
      locked: remainingMs > 0,
    };
  }

  async lock() {
    this.dek = null;
    try {
      this.secretKeys.forEach((k) => {
        const sk = this._getSessionKey(k);
        sessionStorage?.removeItem(sk);
      });
    } catch (e) {
      // best effort
    }
    this.locked = true;
  }

  async clearSecrets() {
    this.secretKeys.forEach((k) => this._setPresence(k, false));
    await this.lock();
    if (!this.available || !this.db) return;
    await this._clear("records");
  }

  async resetVault() {
    this.secretKeys.forEach((k) => this._setPresence(k, false));
    if (!this.db) {
      localStorage.removeItem("tcs_secret_persistence");
      return;
    }
    await this._clear("records");
    await this._clear("keys");
    await this._clear("meta");
    localStorage.removeItem("tcs_vault_pending_migration");
    localStorage.removeItem("tcs_vault_locked_until");
    localStorage.removeItem("tcs_vault_unlock_failures");
    localStorage.removeItem("tcs_vault_health");
    this.setPersistenceMode("session");
    await this.lock();
  }

  async verifyRecords() {
    if (!this.available || !this.db) return;
    const tx = this.db.transaction(["records"], "readonly");
    const store = tx.objectStore("records");
    const presentKeys = new Set();
    await new Promise((resolve) => {
      const req = store.openCursor();
      req.onsuccess = (event) => {
        const cursor = event.target.result;
        if (cursor) {
          presentKeys.add(cursor.value.k);
          cursor.continue();
        } else {
          resolve();
        }
      };
      req.onerror = () => resolve();
    });
    let outOfSync = false;
    this.secretKeys.forEach((k) => {
      const marker = localStorage.getItem(`tcs_secret_present_${k}`) === "1";
      if (marker && !presentKeys.has(k)) {
        this._setPresence(k, false);
        outOfSync = true;
      }
    });
    if (outOfSync) {
      this.health = "out_of_sync";
      localStorage.setItem("tcs_vault_health", "out_of_sync");
      throw new VaultError("OUT_OF_SYNC", "Presence markers mismatched");
    }
  }

  async hydrateSessionSecrets() {
    if (!this.available || !this.db) return;
    const mode = this.getPersistenceMode();
    if (mode !== "device+passphrase") return;
    for (const key of this.secretKeys) {
      if (!this.hasSecretSync(key)) continue;
      const record = await this._get("records", key);
      if (!record) {
        this.health = "out_of_sync";
        localStorage.setItem("tcs_vault_health", "out_of_sync");
        continue;
      }
      try {
        const cryptoKey = this.dek;
        if (!cryptoKey) {
          this.locked = true;
          throw new VaultError("LOCKED", "Vault locked");
        }
        const plain = await this.decryptToStringWithKey(
          { iv: record.iv, ct: record.ct },
          cryptoKey,
        );
        const storageKey = this._getSessionKey(key);
        sessionStorage?.setItem(storageKey, plain);
      } catch (error) {
        this.health = "corrupted";
        localStorage.setItem("tcs_vault_health", "corrupted");
        throw new VaultError("CORRUPTED", "Failed to decrypt secret", error);
      }
    }
  }

  async setSecret(key, value, { cacheInSession = true } = {}) {
    const mode = this.getPersistenceMode();
    if (mode !== "device+passphrase" || !this.available) {
      const storageKey = this._getSessionKey(key);
      sessionStorage?.setItem(storageKey, value ?? "");
      return;
    }

    if (!this.dek) {
      this.locked = true;
      throw new VaultError("LOCKED", "Vault locked");
    }

    const { iv, ct } = await this.encryptStringWithKey(value ?? "", this.dek);
    await this._put("records", {
      k: key,
      iv,
      ct,
      updatedAt: Date.now(),
    });
    this._setPresence(key, true);
    if (cacheInSession) {
      sessionStorage?.setItem(this._getSessionKey(key), value ?? "");
    }
  }

  async getSecret(key) {
    const mode = this.getPersistenceMode();
    if (mode !== "device+passphrase" || !this.available) {
      const storageKey = this._getSessionKey(key);
      return sessionStorage?.getItem(storageKey);
    }

    const record = await this._get("records", key);
    if (!record) return null;
    try {
      const cryptoKey = this.dek;
      if (!cryptoKey) throw new VaultError("LOCKED", "Vault locked");
      const plain = await this.decryptToStringWithKey(
        { iv: record.iv, ct: record.ct },
        cryptoKey,
      );
      return plain;
    } catch (error) {
      throw error instanceof VaultError
        ? error
        : new VaultError("CORRUPTED", "Failed to decrypt secret", error);
    }
  }

  async migrateSecrets(toMode, options = {}) {
    if (!this.available && toMode !== "session") {
      throw new VaultError("UNAVAILABLE", "Secure storage unavailable");
    }
    const currentMode = this.getPersistenceMode();
    if (currentMode === toMode) return;

    localStorage.setItem(
      "tcs_vault_pending_migration",
      JSON.stringify({ to: toMode, ts: Date.now() }),
    );

    const secrets = {};
    for (const key of this.secretKeys) {
      const sessionKey = this._getSessionKey(key);
      const sessionVal = sessionStorage?.getItem(sessionKey);
      if (sessionVal !== null && sessionVal !== undefined) {
        secrets[key] = sessionVal;
        continue;
      }
      if (currentMode !== "session") {
        try {
          const val = await this.getSecret(key);
          if (val !== null && val !== undefined) secrets[key] = val;
        } catch (err) {
          throw new VaultError(
            "MIGRATION_FAILED",
            "Cannot read secrets",
            err,
          );
        }
      }
    }

    try {
      if (toMode === "session") {
        await this.clearSecrets();
        this.setPersistenceMode("session");
        Object.entries(secrets).forEach(([k, v]) => {
          const sk = this._getSessionKey(k);
          sessionStorage?.setItem(sk, v);
        });
        this.dek = null;
        this.locked = false;
      } else if (toMode === "device+passphrase") {
        const passphrase = options?.passphrase;
        if (!passphrase) {
          throw new VaultError(
            "MIGRATION_FAILED",
            "Passphrase required for protected mode",
          );
        }
        // Clear any previous lockout state since we're creating a new vault
        localStorage.removeItem("tcs_vault_locked_until");
        localStorage.removeItem("tcs_vault_unlock_failures");
        const salt = crypto.getRandomValues(new Uint8Array(16));
        const iters = DEFAULT_KDF_ITERS;
        const dek = await this.generateDEK();
        const rawDek = await crypto.subtle.exportKey("raw", dek);
        const kek = await this.deriveKEK(passphrase, salt, iters);
        const wrapIv = crypto.getRandomValues(new Uint8Array(12));
        const wrappedCt = await crypto.subtle.encrypt(
          { name: "AES-GCM", iv: wrapIv },
          kek,
          rawDek,
        );
        await this.setWrappedDEKMeta(
          { iv: wrapIv, ct: wrappedCt },
          salt,
          iters,
        );
        this.dek = await crypto.subtle.importKey(
          "raw",
          rawDek,
          { name: "AES-GCM" },
          false,
          ["encrypt", "decrypt"],
        );
        await this._clear("records");
        this.secretKeys.forEach((k) => this._setPresence(k, false));
        for (const [k, v] of Object.entries(secrets)) {
          const encPayload = await this.encryptStringWithKey(
            v ?? "",
            this.dek,
          );
          await this._put("records", {
            k,
            iv: encPayload.iv,
            ct: encPayload.ct,
            updatedAt: Date.now(),
          });
          this._setPresence(k, true);
          sessionStorage?.setItem(this._getSessionKey(k), v ?? "");
        }
        this.locked = false;
        this.setPersistenceMode("device+passphrase");
      } else {
        throw new VaultError(
          "MIGRATION_FAILED",
          "Unsupported persistence mode",
        );
      }
    } catch (error) {
      throw error instanceof VaultError
        ? error
        : new VaultError("MIGRATION_FAILED", "Migration failed", error);
    } finally {
      localStorage.removeItem("tcs_vault_pending_migration");
    }
  }

  getState() {
    const lockout = this.getLockoutInfo();
    return {
      initialized: this.initialized,
      available: this.available,
      mode: this.getPersistenceMode(),
      locked: this.getPersistenceMode() === "device+passphrase" && !this.dek,
      health: this.health,
      lockout,
    };
  }
}

export class ConfigManager {
  constructor(logger) {
    this.logger = logger || { log: () => {} };
    this.PEPPER = "tcs-v3-pepper-!@#$%^&*()";
    this.secretKeys = new Set(SECRET_KEYS);
    try {
      this.secretStorage =
        typeof sessionStorage !== "undefined" ? sessionStorage : null;
    } catch (e) {
      this.secretStorage = null;
    }
    this.secretVault = new SecretVault(this.logger);
    this.readyPromise = this.secretVault.init();
    this.config = this.loadConfig();
    this.exclusions = this.loadExclusions();
  }
  _obfuscate(str, key) {
    if (!str || !key) return str;
    const combinedKey = key + this.PEPPER;
    let output = "";
    for (let i = 0; i < str.length; i++) {
      const charCode =
        str.charCodeAt(i) ^ combinedKey.charCodeAt(i % combinedKey.length);
      output += String.fromCharCode(charCode);
    }
    return btoa(output);
  }
  _deobfuscate(b64str, key) {
    if (!b64str || !key) return b64str;
    const combinedKey = key + this.PEPPER;
    let output = "";
    const decodedStr = atob(b64str);
    for (let i = 0; i < decodedStr.length; i++) {
      const charCode =
        decodedStr.charCodeAt(i) ^
        combinedKey.charCodeAt(i % combinedKey.length);
      output += String.fromCharCode(charCode);
    }
    return output;
  }
  loadConfig() {
    const defaults = {
      storageType: "s3",
      syncInterval: 15,
      bucketName: "",
      region: "",
      accessKey: "",
      secretKey: "",
      endpoint: "",
      encryptionKey: "",
      googleClientId: "",
    };
    const stored = {};

    const keyMap = {
      storageType: "tcs_storagetype",
      syncInterval: "tcs_aws_syncinterval",
      bucketName: "tcs_aws_bucketname",
      region: "tcs_aws_region",
      accessKey: SECRET_STORAGE_KEYS.accessKey,
      secretKey: SECRET_STORAGE_KEYS.secretKey,
      endpoint: "tcs_aws_endpoint",
      encryptionKey: SECRET_STORAGE_KEYS.encryptionKey,
      googleClientId: "tcs_google_clientid",
    };

    Object.keys(defaults).forEach((key) => {
      const storageKey = keyMap[key];
      if (!storageKey) return;

      // Secrets are kept out of localStorage; hydrate from session only.
      if (this.secretKeys.has(key)) {
        localStorage.removeItem(storageKey);
        const value =
          this.secretStorage?.getItem(storageKey) !== null
            ? this.secretStorage.getItem(storageKey)
            : null;
        if (value !== null) {
          stored[key] = value;
        }
        return;
      }

      const value = localStorage.getItem(storageKey);
      if (value !== null) {
        stored[key] = key === "syncInterval" ? parseInt(value) || 15 : value;
      }
    });
    return { ...defaults, ...stored };
  }
  loadExclusions() {
    const exclusions = localStorage.getItem("tcs_sync-exclusions");
    const userExclusions = exclusions
      ? exclusions
          .split(",")
          .map((item) => item.trim())
          .filter(Boolean)
      : [];
    const systemExclusions = [
      "tcs_storagetype",
      "tcs_aws_bucketname",
      "tcs_aws_accesskey",
      "tcs_aws_secretkey",
      "tcs_aws_region",
      "tcs_aws_endpoint",
      "tcs_google_clientid",
      "tcs_google_access_token",
      "tcs_google_token_expiry",
      "gsi_client_id",
      "tcs_encryptionkey",
      "tcs_last-cloud-sync",
      "tcs_last-daily-backup",
      "tcs_backup-size",
      "tcs_sync-exclusions",
      "tcs_local-metadata",
      "tcs_localMigrated",
      "tcs_migrationBackup",
      "tcs_last-tombstone-cleanup",
      "tcs_autosync_enabled",
      "referrer",
      "TM_useLastVerifiedToken",
      "TM_useStateUpdateHistory",
      "INSTANCE_ID",
      "eruda-console",
      "TM_useExtensionURLs",
      "tcs_secret_persistence",
      "tcs_secret_present_accessKey",
      "tcs_secret_present_secretKey",
      "tcs_secret_present_encryptionKey",
      "tcs_vault_version",
      "tcs_vault_locked_until",
      "tcs_vault_unlock_failures",
      "tcs_vault_pending_migration",
      "tcs_vault_pin_salt",
      "tcs_vault_kdf_iters",
      "tcs_vault_health",
    ];
    return [...systemExclusions, ...userExclusions];
  }

  async initializeSecrets(passphrase = null) {
    await this.readyPromise;
    try {
      await this.secretVault.verifyRecords();
    } catch (e) {
      this.logger.log("warning", "Vault verification issue", e?.message);
    }
    const mode = this.secretVault.getPersistenceMode();
    if (mode === "device+passphrase") {
      if (passphrase) {
        try {
          await this.secretVault.unlockWithPassphrase(passphrase);
          await this.secretVault.hydrateSessionSecrets();
        } catch (e) {
          this.logger.log("warning", "Auto-unlock failed", e?.message);
        }
      } else {
        this.secretVault.locked = true;
      }
    }
    this._syncConfigFromSessionSecrets();

    const sessionHasSecrets = this._sessionHasSecrets();
    if (sessionHasSecrets && mode !== "session") {
      try {
        await this.secretVault.migrateSecrets(
          mode,
          passphrase ? { passphrase } : {},
        );
      } catch (e) {
        this.logger.log("warning", "Deferred migration failed", e?.message);
      }
    }
  }

  _sessionHasSecrets() {
    try {
      return (
        this.secretKeys.size > 0 &&
        Array.from(this.secretKeys).some((k) => {
          const sk = SECRET_STORAGE_KEYS[k];
          return this.secretStorage?.getItem(sk) !== null;
        })
      );
    } catch (e) {
      return false;
    }
  }

  _syncConfigFromSessionSecrets() {
    this.secretKeys.forEach((k) => {
      const sk = SECRET_STORAGE_KEYS[k];
      const val = this.secretStorage?.getItem(sk);
      if (val !== null && val !== undefined) {
        this.config[k] = val;
      }
    });
  }

  get(key) {
    return this.config[key];
  }
  set(key, value) {
    this.config[key] = value;
    if (this.secretKeys.has(key)) {
      const storageKey = SECRET_STORAGE_KEYS[key];
      this.secretStorage?.setItem(storageKey, value ?? "");
      this.logger?.log(
        "warning",
        `set(${key}) writes session only; use setSecret() to persist`,
      );
    }
  }
  async setSecret(key, value) {
    await this.readyPromise;
    await this.secretVault.setSecret(key, value, { cacheInSession: true });
    this.config[key] = value;
  }
  async getSecret(key) {
    await this.readyPromise;
    return await this.secretVault.getSecret(key);
  }
  hasSecretSync(key) {
    return this.secretVault.hasSecretSync(key);
  }
  getSecretPersistenceMode() {
    return this.secretVault.getPersistenceMode();
  }
  setSecretPersistenceMode(mode) {
    this.secretVault.setPersistenceMode(mode);
  }
  save() {
    const keyMap = {
      storageType: "tcs_storagetype",
      syncInterval: "tcs_aws_syncinterval",
      bucketName: "tcs_aws_bucketname",
      region: "tcs_aws_region",
      accessKey: SECRET_STORAGE_KEYS.accessKey,
      secretKey: SECRET_STORAGE_KEYS.secretKey,
      endpoint: "tcs_aws_endpoint",
      encryptionKey: SECRET_STORAGE_KEYS.encryptionKey,
      googleClientId: "tcs_google_clientid",
    };

    Object.keys(this.config).forEach((key) => {
      const storageKey = keyMap[key];
      if (!storageKey) return;
      const valueToStore = this.config[key]?.toString() || "";

      if (this.secretKeys.has(key)) {
        const sessionValue = this.secretStorage?.getItem(storageKey);
        if (sessionValue !== valueToStore) {
          this.logger?.log(
            "warning",
            `Secret '${key}' not persisted via setSecret(); session copy may be stale.`,
          );
        }
        localStorage.removeItem(storageKey);
        this.secretStorage?.setItem(storageKey, valueToStore);
      } else {
        localStorage.setItem(storageKey, valueToStore);
      }
    });
  }
  shouldExclude(key) {
    const always =
      key.startsWith("tcs_") && !key.startsWith("tcs_tombstone_");
    return (
      this.exclusions.includes(key) ||
      always ||
      key.startsWith("gsi_") ||
      key.includes("eruda")
    );
  }
  reloadExclusions() {
    this.exclusions = this.loadExclusions();
  }
}
