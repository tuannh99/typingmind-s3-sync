import { SecretVault, ConfigManager, VaultError } from "./security.js";
import { DataService, CryptoService } from "./data.js";
import { SyncOrchestrator, BackupService } from "./sync.js";
import {
  IStorageProvider,
  S3Service,
  GoogleDriveService,
} from "./providers.js";

class Logger {
  constructor() {
    const urlParams = new URLSearchParams(window.location.search);
    this.enabled = urlParams.get("log") === "true" || urlParams.has("log");
    this.icons = {
      info: "ℹ️",
      success: "✅",
      warning: "⚠️",
      error: "❌",
      start: "🔄",
      skip: "⏭️",
    };
    if (this.enabled) {
      this.loadEruda();
    }
  }
  loadEruda() {
    const isMobile =
      /Android|webOS|iPhone|iPad|iPod|BlackBerry|IEMobile|Opera Mini/i.test(
        navigator.userAgent,
      );
    if (!isMobile) return;
    if (document.getElementById("eruda-script")) return;
    const script = document.createElement("script");
    script.id = "eruda-script";
    script.src = "https://cdn.jsdelivr.net/npm/eruda@3.0.1/eruda.min.js";
    script.onload = () => {
      window.eruda?.init();
    };
    document.head.appendChild(script);
  }
  destroyEruda() {
    window.eruda?.destroy();
    document.getElementById("eruda-script")?.remove();
  }
  log(type, message, data = null) {
    if (!this.enabled) return;
    const timestamp = new Date().toLocaleTimeString();
    const icon = this.icons[type] || "ℹ️";
    const logMessage = `${icon} [${timestamp}] ${message}`;
    switch (type) {
      case "error":
        console.error(logMessage, data || "");
        break;
      case "warning":
        console.warn(logMessage, data || "");
        break;
      default:
        console.log(logMessage, data || "");
    }
  }
  setEnabled(enabled) {
    this.enabled = enabled;
    const url = new URL(window.location);
    if (enabled) {
      url.searchParams.set("log", "");
      this.loadEruda();
    } else {
      url.searchParams.delete("log");
      this.destroyEruda();
    }
    window.history.replaceState({}, "", url);
  }
}

class OperationQueue {
  constructor(logger) {
    this.logger = logger;
    this.queue = new Map();
    this.processing = false;
    this.maxRetries = 3;
    this.activeTimeouts = new Set();
    this.maxQueueSize = 100;
    this.lastCleanup = 0;
  }
  add(operationId, operation, priority = "normal") {
    const now = Date.now();
    if (now - this.lastCleanup > 10 * 60 * 1000) {
      this.cleanupStaleOperations(now);
      this.lastCleanup = now;
    }
    if (this.queue.has(operationId)) {
      this.logger.log("skip", `Operation ${operationId} already queued`);
      return;
    }
    if (this.queue.size >= this.maxQueueSize) {
      this.logger.log(
        "warning",
        `Queue full (${this.maxQueueSize}), removing oldest operation`,
      );
      const oldestKey = this.queue.keys().next().value;
      this.queue.delete(oldestKey);
    }
    this.queue.set(operationId, {
      id: operationId,
      operation,
      priority,
      retries: 0,
      addedAt: now,
    });
    this.logger.log("info", `📋 Queued operation: ${operationId}`);
    this.process();
  }
  cleanupStaleOperations(now) {
    const staleThreshold = 60 * 60 * 1000;
    let removedCount = 0;
    for (const [operationId, operation] of this.queue.entries()) {
      if (
        now - operation.addedAt > staleThreshold &&
        operation.retries >= this.maxRetries
      ) {
        this.queue.delete(operationId);
        removedCount++;
      }
    }
    if (removedCount > 0) {
      this.logger.log(
        "info",
        `🧹 Cleaned up ${removedCount} stale operations from queue`,
      );
    }
  }
  async process() {
    if (this.processing || this.queue.size === 0) return;
    this.processing = true;
    while (this.queue.size > 0) {
      const operations = Array.from(this.queue.values());
      const highPriority = operations.filter((op) => op.priority === "high");
      const nextOp = highPriority.length > 0 ? highPriority[0] : operations[0];
      try {
        this.logger.log("info", `⚡ Executing: ${nextOp.id}`);
        await nextOp.operation();
        this.queue.delete(nextOp.id);
        this.logger.log("success", `✅ Completed: ${nextOp.id}`);
      } catch (error) {
        this.logger.log("error", `❌ Failed: ${nextOp.id}`, error.message);
        if (nextOp.retries < this.maxRetries) {
          nextOp.retries++;
          const delay = Math.min(1000 * Math.pow(2, nextOp.retries), 10000);
          this.logger.log(
            "warning",
            `🔄 Retrying ${nextOp.id} in ${delay}ms (${nextOp.retries}/${this.maxRetries})`,
          );
          const timeoutId = setTimeout(() => {
            this.activeTimeouts.delete(timeoutId);
            if (this.queue.has(nextOp.id)) {
              this.process();
            }
          }, delay);
          this.activeTimeouts.add(timeoutId);
          break;
        } else {
          this.logger.log("error", `💀 Giving up on: ${nextOp.id}`);
          this.queue.delete(nextOp.id);
        }
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    this.processing = false;
  }
  clear() {
    this.queue.clear();
    this.clearTimeouts();
    this.processing = false;
  }
  clearTimeouts() {
    for (const timeoutId of this.activeTimeouts) {
      clearTimeout(timeoutId);
    }
    this.activeTimeouts.clear();
  }
  size() {
    return this.queue.size;
  }
  cleanup() {
    this.logger?.log("info", "🧹 OperationQueue cleanup starting");
    try {
      this.clear();
      this.lastCleanup = 0;
      this.maxRetries = 0;
      this.maxQueueSize = 0;
      this.logger?.log("success", "✅ OperationQueue cleanup completed");
      this.logger = null;
    } catch (error) {
      console.warn("OperationQueue cleanup error:", error);
    }
  }
}

class LeaderElection {
  constructor(channelName, logger) {
    this.channelName = channelName;
    this.logger = logger;
    this.tabId = `tab_${Date.now()}_${Math.random()
      .toString(36)
      .substring(2, 9)}`;
    this.leaderId = null;
    this.isLeader = false;
    this.channel = null;
    this.heartbeatInterval = null;
    this.electionTimeout = null;
    this.leaderTimeout = null;
    this.onBecameLeaderCallback = () => {};
    this.onBecameFollowerCallback = () => {};
    this.HEARTBEAT_INTERVAL = 5000;
    this.FAST_LEADER_TIMEOUT = 12000;
    this.SLOW_LEADER_TIMEOUT = 70000;
    this.ELECTION_TIMEOUT = 100;
    this.visibilityChangeHandler = this.handleVisibilityChange.bind(this);
    try {
      if ("BroadcastChannel" in window) {
        this.channel = new BroadcastChannel(this.channelName);
        this.channel.onmessage = this.handleMessage.bind(this);
        document.addEventListener(
          "visibilitychange",
          this.visibilityChangeHandler,
        );
      } else {
        this.logger.log(
          "warning",
          "BroadcastChannel not supported. Multi-tab sync will not be safe.",
        );
        this.becomeLeader();
      }
    } catch (error) {
      this.logger.log(
        "error",
        "Failed to create BroadcastChannel.",
        error.message,
      );
    }
  }
  elect() {
    if (!this.channel) {
      this.becomeLeader();
      return;
    }
    this.logger.log(
      "info",
      `[LeaderElection] Tab ${this.tabId} starting election.`,
    );
    this.clearElectionTimeout();
    this.postMessage({ type: "request-leader" });
    this.electionTimeout = setTimeout(() => {
      this.logger.log(
        "info",
        `[LeaderElection] No leader responded within ${this.ELECTION_TIMEOUT}ms.`,
      );
      this.becomeLeader();
    }, this.ELECTION_TIMEOUT);
  }
  handleVisibilityChange() {
    if (document.visibilityState === "visible" && this.isLeader) {
      this.logger.log(
        "info",
        `[LeaderElection] Tab ${this.tabId} became visible and believes it's the leader. Re-running election to confirm.`,
      );
      this.elect();
    }

    if (this.isLeader) {
      this.postMessage({
        type: "ping",
        id: this.tabId,
        visibilityState: document.visibilityState,
      });
    }
  }
  becomeLeader() {
    this.logger.log(
      "info",
      `[LeaderElection] 👑 Tab ${this.tabId} is now the LEADER.`,
    );
    this.isLeader = true;
    this.leaderId = this.tabId;
    this.clearElectionTimeout();
    this.clearLeaderTimeout();
    if (this.channel) {
      this.postMessage({ type: "iam-leader", id: this.tabId });
      if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = setInterval(() => {
        this.postMessage({
          type: "ping",
          id: this.tabId,
          visibilityState: document.visibilityState,
        });
      }, this.HEARTBEAT_INTERVAL);
    }
    this.onBecameLeaderCallback();
  }
  becomeFollower(leaderId) {
    if (this.isLeader) {
      this.logger.log(
        "info",
        `[LeaderElection] 🚶‍♀️ Tab ${this.tabId} is now a FOLLOWER.`,
      );
    }
    this.isLeader = false;
    this.leaderId = leaderId;
    this.clearElectionTimeout();
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = null;
    }
    this.resetLeaderTimeout();
    this.onBecameFollowerCallback();
  }
  handleMessage(event) {
    const msg = event.data;
    if (!msg || !msg.type) return;
    switch (msg.type) {
      case "request-leader":
        if (this.isLeader) {
          this.postMessage({ type: "pong", id: this.tabId });
        }
        break;
      case "iam-leader":
        if (msg.id !== this.tabId) {
          this.becomeFollower(msg.id);
        }
        break;
      case "leader-unloading":
        if (msg.id === this.leaderId) {
          this.logger.log(
            "info",
            `[LeaderElection] Leader ${msg.id} is unloading. Starting new election immediately.`,
          );
          this.leaderId = null;
          this.elect();
        }
        break;
      case "pong":
        if (msg.id !== this.tabId) {
          this.becomeFollower(msg.id);
        }
        break;
      case "ping":
        if (msg.id !== this.tabId && msg.id === this.leaderId) {
          this.resetLeaderTimeout(msg.visibilityState);
        }
        break;
    }
  }
  resetLeaderTimeout(leaderVisibilityState = "visible") {
    this.clearLeaderTimeout();
    const timeout =
      leaderVisibilityState === "visible"
        ? this.FAST_LEADER_TIMEOUT
        : this.SLOW_LEADER_TIMEOUT;
    this.leaderTimeout = setTimeout(() => {
      this.logger.log(
        "warning",
        `[LeaderElection] Leader ${this.leaderId} timed out (state: ${leaderVisibilityState}). Starting new election.`,
      );
      this.leaderId = null;
      this.elect();
    }, timeout);
  }
  clearElectionTimeout() {
    if (this.electionTimeout) {
      clearTimeout(this.electionTimeout);
      this.electionTimeout = null;
    }
  }
  clearLeaderTimeout() {
    if (this.leaderTimeout) {
      clearTimeout(this.leaderTimeout);
      this.leaderTimeout = null;
    }
  }
  postMessage(msg) {
    try {
      this.channel?.postMessage(msg);
    } catch (error) {
      this.logger.log(
        "error",
        "[LeaderElection] Failed to post message.",
        error.message,
      );
    }
  }
  onBecameLeader(callback) {
    this.onBecameLeaderCallback = callback;
  }
  onBecameFollower(callback) {
    this.onBecameFollowerCallback = callback;
  }
  cleanup() {
    this.logger.log("info", "[LeaderElection] Cleaning up.");
    if (this.isLeader) {
      this.postMessage({ type: "leader-unloading", id: this.tabId });
    }
    if (this.channel) {
      this.channel.close();
      this.channel = null;
    }
    document.removeEventListener(
      "visibilitychange",
      this.visibilityChangeHandler,
    );
    if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
    this.clearElectionTimeout();
    this.clearLeaderTimeout();
  }
}

class CloudSyncApp {
  constructor() {
    this.footerHTML = "";
    this.logger = new Logger();
    this.config = new ConfigManager(this.logger);
    this.operationQueue = new OperationQueue(this.logger);
    this.dataService = new DataService(
      this.config,
      this.logger,
      this.operationQueue,
    );
    this.cryptoService = new CryptoService(this.config, this.logger);

    this.storageService = null;
    this.providerRegistry = new Map();

    this.syncOrchestrator = null;
    this.backupService = null;

    this.autoSyncInterval = null;
    this.eventListeners = [];
    this.modalCleanupCallbacks = [];
    this.noSyncMode = false;
    this.diagnosticsExpanded = false;
    this.backupsExpanded = false;
    this.providerExpanded = false;
    this.commonExpanded = false;
    this.hasShownTokenExpiryAlert = false;
    this.leaderElection = null;
    // Load auto-sync enabled state from localStorage (device-specific, not synced)
    this.autoSyncEnabled = this.getAutoSyncEnabled();
  }

  getAutoSyncEnabled() {
    const stored = localStorage.getItem("tcs_autosync_enabled");
    // Default to true (enabled) if not set
    return stored === null ? true : stored === "true";
  }

  setAutoSyncEnabled(enabled) {
    this.autoSyncEnabled = enabled;
    localStorage.setItem("tcs_autosync_enabled", enabled.toString());
    this.logger.log("info", `Auto-sync ${enabled ? "enabled" : "disabled"}`);

    if (enabled) {
      // Re-start auto-sync if it was disabled
      if (this.storageService?.isConfigured() && !this.noSyncMode) {
        this.startAutoSync();
      }
    } else {
      // Stop auto-sync
      if (this.autoSyncInterval) {
        clearInterval(this.autoSyncInterval);
        this.autoSyncInterval = null;
        this.logger.log("info", "Auto-sync interval cleared");
      }
    }
  }

  setupAccordion(modal) {
    const sections = [
      "sync-diagnostics",
      "available-backups",
      "provider-settings",
      "common-settings",
      "tombstones",
    ];

    const setSectionState = (sectionName, expand) => {
      const content = modal.querySelector(`#${sectionName}-content`);
      const chevron = modal.querySelector(`#${sectionName}-chevron`);
      if (content && chevron) {
        if (expand) {
          content.classList.remove("hidden");
          chevron.style.transform = "rotate(180deg)";
        } else {
          content.classList.add("hidden");
          chevron.style.transform = "rotate(0deg)";
        }
      }
    };

    sections.forEach((sectionName) => {
      const header = modal.querySelector(`#${sectionName}-header`);
      if (header) {
        const clickHandler = () => {
          const isCurrentlyOpen = !modal
            .querySelector(`#${sectionName}-content`)
            .classList.contains("hidden");

          sections.forEach((s) => setSectionState(s, false));

          if (!isCurrentlyOpen) {
            setSectionState(sectionName, true);
          }
        };
        header.addEventListener("click", clickHandler);

        this.modalCleanupCallbacks.push(() => {
          header.removeEventListener("click", clickHandler);
        });
      }
    });

    if (
      !this.backupsExpanded &&
      !this.providerExpanded &&
      !this.commonExpanded
    ) {
      setSectionState("sync-diagnostics", true);
    }
  }

  registerProvider(typeName, providerClass) {
    if (
      !providerClass ||
      !(providerClass.prototype instanceof IStorageProvider)
    ) {
      this.logger.log(
        "error",
        `Attempted to register invalid provider: ${typeName}`,
      );
      return;
    }
    this.providerRegistry.set(typeName, providerClass);
  }

  async initialize() {
    this.logger.log("start", "Initializing TypingmindCloud Sync V4.2");

    await this.config.initializeSecrets();

    const urlParams = new URLSearchParams(window.location.search);
    this.noSyncMode =
      urlParams.get("nosync") === "true" || urlParams.has("nosync");

    const vaultState = this.config.secretVault.getState();
    if (vaultState.mode === "device+passphrase" && vaultState.locked) {
      const unlocked = await this.promptVaultUnlock();
      if (!unlocked) {
        this.logger.log(
          "warning",
          "Vault locked; running with limited functionality until unlocked.",
        );
      }
    }

    const urlConfig = this.getConfigFromUrlParams();
    if (urlConfig.hasParams) {
      Object.keys(urlConfig.config).forEach((key) => {
        if (key === "exclusions") {
          localStorage.setItem(
            "tcs_sync-exclusions",
            urlConfig.config.exclusions,
          );
          this.config.reloadExclusions();
        } else {
          this.config.set(key, urlConfig.config[key]);
        }
      });
      this.config.save();
      this.logger.log("info", "Applied and saved URL parameters to config.");
      this.removeConfigFromUrl();
    }

    const storageType = this.config.get("storageType") || "s3";
    this.logger.log("info", `Selected storage provider: ${storageType}`);

    try {
      const ProviderClass = this.providerRegistry.get(storageType);
      if (ProviderClass) {
        this.storageService = new ProviderClass(
          this.config,
          this.cryptoService,
          this.logger,
        );
      } else {
        throw new Error(`Unsupported storage type: '${storageType}'`);
      }
    } catch (error) {
      this.logger.log(
        "error",
        "Failed to instantiate storage provider.",
        error.message,
      );
      this.updateSyncStatus("error");
      return;
    }

    this.syncOrchestrator = new SyncOrchestrator(
      this.config,
      this.dataService,
      this.storageService,
      this.logger,
      this.operationQueue,
    );
    this.backupService = new BackupService(
      this.dataService,
      this.storageService,
      this.logger,
    );

    this.leaderElection = new LeaderElection(
      "tcs-leader-election",
      this.logger,
    );
    this.leaderElection.onBecameLeader(() => {
      this.logger.log(
        "info",
        "👑 This tab is now the leader. Starting background tasks.",
      );
      this.runLeaderTasks();
    });
    this.leaderElection.onBecameFollower(() => {
      this.logger.log(
        "info",
        "🚶‍♀️ This tab is now a follower. Stopping background tasks.",
      );
      if (this.autoSyncInterval) {
        clearInterval(this.autoSyncInterval);
        this.autoSyncInterval = null;
      }
    });

    await this.waitForDOM();
    this.insertSyncButton();

    if (urlConfig.autoOpen || urlConfig.hasParams) {
      this.logger.log("info", "Auto-opening sync modal due to URL parameters");
      setTimeout(() => this.openSyncModal(), 1000);
    }

    if (this.noSyncMode) {
      this.logger.log(
        "info",
        "🚫 NoSync mode enabled - sync and backup tasks disabled.",
      );
      if (this.storageService.isConfigured()) {
        try {
          await this.storageService.initialize();
        } catch (error) {
          this.logger.log(
            "error",
            `Storage service failed to initialize in NoSync mode: ${error.message}`,
          );
        }
      }
    } else {
      if (this.storageService.isConfigured()) {
        try {
          await this.storageService.initialize();
          this.leaderElection.elect();
        } catch (error) {
          this.logger.log("error", "Initialization failed", error.message);
          this.updateSyncStatus("error");
        }
      } else {
        this.logger.log(
          "info",
          "Storage provider not configured. Running in limited capacity.",
        );
        if (!this.checkMandatoryConfig()) {
          alert(
            "⚠️ Cloud Sync Configuration Required\n\nPlease click the Sync button to open settings and configure your chosen cloud provider, then reload the page.",
          );
        }
      }
    }
  }

  handleExpiredToken() {
    this.updateSyncStatus("error");
    if (!this.hasShownTokenExpiryAlert) {
      this.hasShownTokenExpiryAlert = true;
      this.logger.log(
        "warning",
        "Google Drive session expired. User must re-authenticate.",
      );
      setTimeout(
        () => {
          this.hasShownTokenExpiryAlert = false;
        },
        5 * 60 * 1000,
      );
    }
  }

  async promptVaultUnlock() {
    const formatRemaining = (ms) => {
      const totalSeconds = Math.max(0, Math.ceil(ms / 1000));
      const minutes = Math.floor(totalSeconds / 60);
      const seconds = totalSeconds % 60;
      if (minutes > 0) {
        return `${minutes}m ${seconds.toString().padStart(2, "0")}s`;
      }
      return `${seconds}s`;
    };

    const buildModal = () => {
      const overlay = document.createElement("div");
      overlay.className = "tcs-unlock-overlay";
      overlay.style.cssText =
        "position: fixed; inset: 0; background: rgba(0,0,0,0.65); backdrop-filter: blur(4px); display: flex; align-items: center; justify-content: center; z-index: 10000; padding: 12px;";

      const modal = document.createElement("div");
      modal.className =
        "tcs-unlock-modal bg-zinc-900 border border-zinc-700 text-white rounded-2xl shadow-2xl w-full max-w-md";
      modal.innerHTML = `
        <style>
          #tcs-unlock-passphrase {
            -webkit-appearance: none;
            -moz-appearance: none;
            appearance: none;
            background-color: rgba(39, 39, 42, 0.5) !important;
            color: white !important;
            -webkit-text-fill-color: white !important;
            caret-color: white !important;
            color-scheme: dark;
          }
          #tcs-unlock-passphrase::placeholder {
            -webkit-text-fill-color: #71717a !important;
            color: #71717a !important;
            opacity: 1 !important;
          }
          #tcs-unlock-passphrase:-webkit-autofill,
          #tcs-unlock-passphrase:-webkit-autofill:hover,
          #tcs-unlock-passphrase:-webkit-autofill:focus,
          #tcs-unlock-passphrase:-webkit-autofill:active {
            -webkit-box-shadow: 0 0 0 30px rgba(39, 39, 42, 1) inset !important;
            -webkit-text-fill-color: white !important;
            caret-color: white !important;
          }
        </style>
        <div class="p-6 space-y-5">
          <div class="flex items-start justify-between gap-4">
            <div class="flex items-start gap-3">
              <div class="w-10 h-10 rounded-xl bg-blue-500/10 flex items-center justify-center flex-shrink-0">
                <svg class="w-5 h-5 text-blue-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                  <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 15v2m-6 4h12a2 2 0 002-2v-6a2 2 0 00-2-2H6a2 2 0 00-2 2v6a2 2 0 002 2zm10-10V7a4 4 0 00-8 0v4h8z"/>
                </svg>
              </div>
              <div>
                <h2 class="text-lg font-semibold text-white">Unlock Vault</h2>
                <p class="text-sm text-zinc-400 mt-0.5">Enter your passphrase to access stored secrets.</p>
              </div>
            </div>
            <button id="tcs-unlock-close" class="w-8 h-8 flex items-center justify-center rounded-lg text-zinc-500 hover:text-white hover:bg-zinc-800 transition-colors" aria-label="Close">
              <svg class="w-5 h-5" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M6 18L18 6M6 6l12 12"/>
              </svg>
            </button>
          </div>

          <div id="tcs-unlock-error" class="hidden text-sm text-red-300 bg-red-500/10 border border-red-500/30 rounded-xl px-4 py-3"></div>

          <div id="tcs-unlock-lockout" class="hidden text-sm bg-amber-500/10 border border-amber-500/30 text-amber-200 rounded-xl px-4 py-3 space-y-1">
            <div class="font-medium">Too many attempts</div>
            <div id="tcs-unlock-lockout-text" class="text-amber-300/90 text-xs">Please wait...</div>
          </div>

          <div class="space-y-2">
            <label class="text-sm font-medium text-zinc-300">Passphrase</label>
            <div class="relative">
              <input id="tcs-unlock-passphrase" type="password" autocomplete="off" class="w-full px-4 py-3 pr-16 rounded-xl border border-zinc-700 text-sm focus:outline-none focus:ring-2 focus:ring-blue-500 focus:border-transparent disabled:opacity-50 disabled:cursor-not-allowed transition-colors" placeholder="Enter your passphrase" />
              <button id="tcs-unlock-toggle" type="button" class="absolute right-3 top-1/2 -translate-y-1/2 text-xs text-zinc-400 hover:text-white px-2 py-1 rounded-md hover:bg-zinc-700 transition-colors">Show</button>
            </div>
            <p class="text-xs text-zinc-500">Your passphrase never leaves this device.</p>
          </div>

          <div class="flex items-center justify-between pt-2">
            <button id="tcs-unlock-reset" class="text-xs text-zinc-400 hover:text-amber-300 transition-colors">Forgot passphrase?</button>
            <div class="flex items-center gap-2">
              <button id="tcs-unlock-cancel" class="px-4 py-2 rounded-xl text-sm text-zinc-300 hover:text-white border border-zinc-700 hover:border-zinc-600 hover:bg-zinc-800 transition-colors">Skip</button>
              <button id="tcs-unlock-submit" class="px-5 py-2 rounded-xl text-sm font-medium text-white bg-blue-600 hover:bg-blue-500 disabled:opacity-50 disabled:cursor-not-allowed transition-colors">Unlock</button>
            </div>
          </div>
        </div>
      `;

      overlay.appendChild(modal);
      document.body.appendChild(overlay);
      return { overlay, modal };
    };

    return await new Promise((resolve) => {
      const { overlay, modal } = buildModal();
      const passInput = modal.querySelector("#tcs-unlock-passphrase");
      const submitBtn = modal.querySelector("#tcs-unlock-submit");
      const cancelBtn = modal.querySelector("#tcs-unlock-cancel");
      const closeBtn = modal.querySelector("#tcs-unlock-close");
      const resetBtn = modal.querySelector("#tcs-unlock-reset");
      const toggleBtn = modal.querySelector("#tcs-unlock-toggle");
      const errorBox = modal.querySelector("#tcs-unlock-error");
      const lockoutBox = modal.querySelector("#tcs-unlock-lockout");
      const lockoutText = modal.querySelector("#tcs-unlock-lockout-text");
      let timerId = null;
      let closed = false;
      let isLocked = false;

      const teardown = (result) => {
        if (closed) return;
        closed = true;
        if (timerId) clearInterval(timerId);
        overlay.remove();
        resolve(result);
      };

      const updateLockout = () => {
        const info = this.config.secretVault.getLockoutInfo();
        isLocked = info.locked && info.remainingMs > 0;
        if (isLocked) {
          lockoutBox.classList.remove("hidden");
          lockoutText.textContent = `Try again in ${formatRemaining(
            info.remainingMs,
          )}`;
          submitBtn.textContent = "Locked";
          submitBtn.disabled = true;
          passInput.disabled = true;
          passInput.value = "";
        } else {
          lockoutBox.classList.add("hidden");
          submitBtn.disabled = false;
          submitBtn.textContent = "Unlock";
          passInput.disabled = false;
        }
      };

      const showError = (msg) => {
        if (!msg) {
          errorBox.classList.add("hidden");
          return;
        }
        errorBox.textContent = msg;
        errorBox.classList.remove("hidden");
      };

      const setBusy = (busy) => {
        submitBtn.disabled = busy || isLocked;
        submitBtn.textContent = busy
          ? "Unlocking..."
          : isLocked
            ? "Locked"
            : "Unlock";
        passInput.disabled = busy || isLocked;
      };

      const handleReset = async () => {
        const confirmReset = confirm(
          "Resetting will forget all encrypted secrets on this device. You will need to re-enter your credentials. Continue?",
        );
        if (!confirmReset) return;
        try {
          await this.config.secretVault.resetVault();
          this.config.setSecretPersistenceMode("session");
          await this.config.initializeSecrets();
          alert(
            "Vault reset. Please re-enter credentials in Cloud Sync settings.",
          );
        } catch (error) {
          alert(`Failed to reset vault: ${error?.message || "Unknown error"}.`);
        } finally {
          teardown(false);
        }
      };

      const attemptUnlock = async () => {
        const info = this.config.secretVault.getLockoutInfo();
        if (info.locked) {
          updateLockout();
          return;
        }
        const passphrase = passInput.value.trim();
        if (!passphrase) {
          showError("Enter your passphrase to unlock.");
          passInput.focus();
          return;
        }
        showError("");
        setBusy(true);
        try {
          await this.config.secretVault.unlockWithPassphrase(passphrase);
          await this.config.initializeSecrets(passphrase);
          this.logger.log("success", "Vault unlocked and session hydrated");
          teardown(true);
        } catch (error) {
          this.logger.log(
            "warning",
            "Vault unlock attempt failed",
            error?.message,
          );
          let message =
            error?.message ||
            "Vault unlock failed. Please try again or reset the vault.";
          if (error instanceof VaultError) {
            switch (error.code) {
              case "BAD_PASSPHRASE":
                message = "Incorrect passphrase. Try again.";
                break;
              case "LOCKED": {
                const lockInfo = this.config.secretVault.getLockoutInfo();
                const duration = formatRemaining(lockInfo.remainingMs);
                message = `Too many attempts. Try again in ${duration}.`;
                break;
              }
              case "CORRUPTED":
                message =
                  "Vault looks corrupted. Reset the vault and re-enter credentials.";
                break;
              default:
                message = error.message || "Vault unlock failed.";
            }
          }
          updateLockout();
          showError(message);
        } finally {
          setBusy(false);
          passInput.focus();
        }
      };

      submitBtn.addEventListener("click", attemptUnlock);
      passInput.addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
          e.preventDefault();
          attemptUnlock();
        }
      });
      cancelBtn?.addEventListener("click", () => teardown(false));
      closeBtn?.addEventListener("click", () => teardown(false));
      overlay.addEventListener("click", (e) => {
        if (e.target === overlay) {
          teardown(false);
        }
      });
      resetBtn?.addEventListener("click", (e) => {
        e.preventDefault();
        handleReset();
      });
      toggleBtn?.addEventListener("click", () => {
        const isPassword = passInput.type === "password";
        passInput.type = isPassword ? "text" : "password";
        toggleBtn.textContent = isPassword ? "Hide" : "Show";
        passInput.focus({ preventScroll: true });
      });

      document.addEventListener(
        "keydown",
        (e) => {
          if (e.key === "Escape") {
            teardown(false);
          }
        },
        { once: true },
      );

      updateLockout();
      timerId = setInterval(updateLockout, 1000);
      setTimeout(() => passInput.focus(), 50);
    });
  }

  checkMandatoryConfig() {
    const storageType = this.config.get("storageType");
    if (storageType === "s3") {
      const hasSecrets =
        this.config.hasSecretSync("accessKey") &&
        this.config.hasSecretSync("secretKey") &&
        this.config.hasSecretSync("encryptionKey");
      return !!(
        this.config.get("bucketName") &&
        this.config.get("region") &&
        hasSecrets
      );
    }
    if (storageType === "googleDrive") {
      return !!(
        this.config.get("googleClientId") &&
        this.config.hasSecretSync("encryptionKey")
      );
    }
    return false;
  }

  isSnapshotAvailable() {
    return this.storageService && this.storageService.isConfigured();
  }

  getConfigFromUrlParams() {
    const urlParams = new URLSearchParams(window.location.search);
    const config = {};
    const autoOpen = urlParams.has("config") || urlParams.has("autoconfig");

    // Only allow non-sensitive parameters; ignore any secrets in URL.
    const paramMap = {
      storagetype: "storageType",
      bucket: "bucketName",
      bucketname: "bucketName",
      region: "region",
      endpoint: "endpoint",
      syncinterval: "syncInterval",
      exclusions: "exclusions",
      googleclientid: "googleClientId",
    };

    const sanitize = (value) => {
      if (value === null || value === undefined) return null;
      const trimmed = value.toString().trim();
      // Allow common URL-safe characters only.
      return /^[\w\-.:/@+ ]{0,256}$/.test(trimmed) ? trimmed : null;
    };

    let hasConfigParams = false;
    for (const [urlParam, configKey] of Object.entries(paramMap)) {
      const raw = urlParams.get(urlParam);
      const value = sanitize(raw);
      if (value !== null) {
        config[configKey] = value;
        hasConfigParams = true;
      }
    }

    return {
      config: config,
      hasParams: hasConfigParams,
      autoOpen: autoOpen,
    };
  }

  removeConfigFromUrl() {
    const url = new URL(window.location);
    const params = url.searchParams;
    const paramsToRemove = [
      "storagetype",
      "bucket",
      "bucketname",
      "region",
      "accesskey",
      "secretkey",
      "endpoint",
      "encryptionkey",
      "syncinterval",
      "exclusions",
      "googleclientid",
      "config",
      "autoconfig",
    ];
    let removedSomething = false;
    paramsToRemove.forEach((p) => {
      if (params.has(p)) {
        params.delete(p);
        removedSomething = true;
      }
    });
    if (removedSomething) {
      window.history.replaceState({}, document.title, url.toString());
      this.logger.log("info", "Removed configuration parameters from URL.");
    }
  }

  async waitForDOM() {
    if (document.readyState === "loading") {
      return new Promise((resolve) =>
        document.addEventListener("DOMContentLoaded", resolve),
      );
    }
  }

  insertSyncButton() {
    if (document.querySelector('[data-element-id="workspace-tab-cloudsync"]'))
      return;
    const style = document.createElement("style");
    style.textContent = `#sync-status-dot { position: absolute; top: 2px; width: 8px; height: 8px; border-radius: 50%; background-color: #6b7280; display: none; z-index: 10; }`;
    document.head.appendChild(style);
    const button = document.createElement("button");
    button.setAttribute("data-element-id", "workspace-tab-cloudsync");
    button.className =
      "min-w-[58px] sm:min-w-0 sm:aspect-auto aspect-square cursor-default h-12 md:h-[50px] flex-col justify-start items-start inline-flex focus:outline-0 focus:text-white w-full relative";
    button.innerHTML = `<span class="text-white/70 hover:bg-white/20 self-stretch h-12 md:h-[50px] px-0.5 py-1.5 rounded-xl flex-col justify-start items-center gap-1.5 flex transition-colors"><div class="relative"><svg class="w-5 h-5" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 18 18"><g fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M9 4.5A4.5 4.5 0 0114.5 9M9 13.5A4.5 4.5 0 013.5 9"/><polyline points="9,2.5 9,4.5 11,4.5"/><polyline points="9,15.5 9,13.5 7,13.5"/></g></svg><div id="sync-status-dot"></div></div><span class="font-normal self-stretch text-center text-xs leading-4 md:leading-none">Sync</span></span>`;
    button.addEventListener("click", () => this.openSyncModal());
    const chatButton = document.querySelector(
      'button[data-element-id="workspace-tab-chat"]',
    );
    if (chatButton?.parentNode) {
      chatButton.parentNode.insertBefore(button, chatButton.nextSibling);
    }
  }

  updateSyncStatus(status = "success") {
    const dot = document.getElementById("sync-status-dot");
    if (!dot) return;
    const colors = {
      success: "#22c55e",
      error: "#ef4444",
      warning: "#eab308",
      syncing: "#3b82f6",
    };
    dot.style.backgroundColor = colors[status] || "#6b7280";
    dot.style.display = "block";
  }

  openSyncModal() {
    if (document.querySelector(".cloud-sync-modal")) return;
    this.logger.log("start", "Opening sync modal");
    this.createModal();
  }

  createModal() {
    const overlay = document.createElement("div");
    overlay.className = "modal-overlay";
    overlay.style.cssText = `position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.5); display: flex; align-items: center; justify-content: center; z-index: 9999;`;
    const modal = document.createElement("div");
    modal.className = "cloud-sync-modal";
    modal.innerHTML = this.getModalHTML();
    overlay.appendChild(modal);
    document.body.appendChild(overlay);
    this.setupModalEventListeners(modal, overlay);
  }

  getModalHTML() {
    const modeStatus = this.noSyncMode
      ? `<div class="mb-3 p-2 bg-orange-600 rounded-lg border border-orange-500">
           <div class="text-center text-sm font-medium">
             🚫 NoSync Mode Active - Only snapshot functionality available
           </div>
         </div>`
      : "";
    const persistence = this.config.getSecretPersistenceMode();
    return `<div class="text-white text-left text-sm">
      <!-- Modal Header (Fixed) -->
      <div class="cloud-sync-modal-header">
        <div class="flex justify-between items-center gap-3">
          <h3 class="text-xl font-bold text-white">Cloud Sync</h3>
          <div class="flex items-center gap-2">
            <span class="text-sm text-zinc-400">Auto-Sync</span>
            <input type="checkbox" id="auto-sync-toggle" class="h-4 w-4 text-blue-600 focus:ring-blue-500 border-gray-300 rounded cursor-pointer" ${this.autoSyncEnabled ? "checked" : ""} ${this.noSyncMode ? "disabled" : ""}>
          </div>
        </div>
        ${modeStatus}
      </div>
      
      <!-- Modal Content (Scrollable) -->
      <div class="cloud-sync-modal-content">
        <div class="space-y-3">

        <!-- Sync Diagnostics Section -->
        <div class="mt-4 bg-zinc-800 px-3 py-2 rounded-lg border border-zinc-700">
          <div class="flex items-center justify-between mb-2 cursor-pointer select-none" id="sync-diagnostics-header">
            <div class="flex items-center gap-2">
              <label class="block text-sm font-medium text-zinc-300">Sync Diagnostics</label>
              <span id="sync-overall-status" class="text-lg">✅</span>
            </div>
            <div class="flex items-center gap-1">
              <svg id="sync-diagnostics-chevron" class="w-4 h-4 text-zinc-400 transform transition-transform duration-200" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"></path></svg>
            </div>
          </div>
          <div id="sync-diagnostics-content" class="overflow-x-auto hidden">
            <table id="sync-diagnostics-table" class="w-full text-xs text-zinc-300 border-collapse">
              <thead><tr class="border-b border-zinc-600"><th class="text-left py-1 px-2 font-medium">Type</th><th class="text-right py-1 px-2 font-medium">Count</th></tr></thead>
              <tbody id="sync-diagnostics-body"><tr><td colspan="2" class="text-center py-2 text-zinc-500">Loading...</td></tr></tbody>
            </table>
              <div class="flex items-center justify-between mt-3 pt-2 border-t border-zinc-700">
                <div id="sync-diagnostics-last-sync" class="flex items-center gap-1.5 text-xs text-zinc-400" title="Last successful sync with cloud">
                  <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 8v4l3 3m6-3a9 9 0 11-18 0 9 9 0 0118 0z"></path></svg>
                  <span>Loading...</span>
                </div>
                <div class="flex items-center gap-3">
                  <button id="force-import-btn" class="px-2 py-1 text-xs text-white bg-blue-600 rounded-md hover:bg-blue-700 disabled:bg-gray-500 disabled:cursor-not-allowed" title="Force Import from Cloud\nOverwrites local data with cloud data.">Import ↙</button>
                  <button id="force-export-btn" class="px-2 py-1 text-xs text-white bg-blue-600 rounded-md hover:bg-blue-700 disabled:bg-gray-500 disabled:cursor-not-allowed" title="Force Export to Cloud\nOverwrites cloud data with local data.">Export ↗</button>
                  <button id="sync-diagnostics-refresh" class="p-1.5 text-white bg-green-600 rounded-md hover:bg-green-700 disabled:bg-gray-500 disabled:cursor-not-allowed transition-colors duration-200" title="Refresh diagnostics">
                    <svg id="refresh-icon" class="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15"></path></svg>
                    <svg id="checkmark-icon" class="w-4 h-4 hidden" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M5 13l4 4L19 7"></path></svg>
                  </button>
                </div>
            </div>
          </div>
        </div>

        <!-- Available Backups Section -->
        <div class="mt-4 bg-zinc-800 px-3 py-2 rounded-lg border border-zinc-700">
          <div class="flex items-center justify-between mb-2 cursor-pointer select-none" id="available-backups-header">
            <label class="block text-sm font-medium text-zinc-300">Available Backups</label>
            <div class="flex items-center gap-1">
              <svg id="available-backups-chevron" class="w-4 h-4 text-zinc-400 transform transition-transform duration-200" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"></path></svg>
            </div>
          </div>
          <div id="available-backups-content" class="space-y-2 hidden">
            <div class="w-full">
              <select id="backup-files" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white">
                <option value="">Please configure your provider first</option>
              </select>
            </div>
            <div class="flex justify-end gap-2">
              <button id="restore-backup-btn" class="px-2 py-1.5 text-sm text-white bg-green-600 rounded-md hover:bg-green-700 disabled:bg-gray-500 disabled:cursor-not-allowed" disabled>Restore</button>
              <button id="delete-backup-btn" class="px-2 py-1.5 text-sm text-white bg-red-600 rounded-md hover:bg-red-700 disabled:bg-gray-500 disabled:cursor-not-allowed" disabled>Delete</button>
            </div>
          </div>
        </div>

        <!-- Storage Provider Settings Section -->
        <div class="mt-4 bg-zinc-800 px-3 py-2 rounded-lg border border-zinc-700">
          <div class="flex items-center justify-between mb-2 cursor-pointer select-none" id="provider-settings-header">
            <label class="block text-sm font-medium text-zinc-300">Storage Provider Settings</label>
            <div class="flex items-center gap-1">
              <svg id="provider-settings-chevron" class="w-4 h-4 text-zinc-400 transform transition-transform duration-200" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"></path></svg>
            </div>
          </div>
          <div id="provider-settings-content" class="space-y-3 hidden">
            <div>
              <label for="storage-type-select" class="block text-sm font-medium text-zinc-300">Storage Provider</label>
              <select id="storage-type-select" class="mt-1 w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white">
                <!-- Options will be populated by JavaScript -->
              </select>
            </div>
            <div id="provider-settings-container">
              <!-- Provider-specific UI will be injected here -->
            </div>
          </div>
        </div>

        <!-- Common Settings Section -->
        <div class="mt-4 bg-zinc-800 px-3 py-2 rounded-lg border border-zinc-700">
          <div class="flex items-center justify-between mb-2 cursor-pointer select-none" id="common-settings-header">
            <label class="block text-sm font-medium text-zinc-300">Common Settings</label>
            <div class="flex items-center gap-1">
              <svg id="common-settings-chevron" class="w-4 h-4 text-zinc-400 transform transition-transform duration-200" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"></path></svg>
            </div>
          </div>
          <div id="common-settings-content" class="space-y-3 hidden">
            <div class="flex space-x-4">
              <div class="w-1/2">
                <label for="sync-interval" class="block text-sm font-medium text-zinc-300">Sync Interval (sec)</label>
                <input id="sync-interval" name="sync-interval" type="number" min="15" value="${this.config.get(
                  "syncInterval",
                )}" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
              </div>
              <div class="w-1/2">
                <label for="encryption-key" class="block text-sm font-medium text-zinc-300">Encryption Key <span class="text-red-400">*</span></label>
                <input id="encryption-key" name="encryption-key" type="password" value="${
                  this.config.get("encryptionKey") || ""
                }" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
              </div>
            </div>
            <div class="space-y-2">
              <label for="secret-persistence" class="block text-sm font-medium text-zinc-300">Secret Persistence</label>
              <select id="secret-persistence" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white">
                <option value="session" ${persistence === "session" ? "selected" : ""}>Do not remember (session only)</option>
                <option value="device+passphrase" ${
                  persistence === "device+passphrase" ? "selected" : ""
                }>Passphrase required</option>
              </select>
              <p class="text-xs text-zinc-400" id="secret-persistence-hint">Choose how API keys are kept on this device.</p>
              <div id="passphrase-container" class="space-y-2 hidden">
                <div>
                  <label for="vault-passphrase" class="block text-sm font-medium text-zinc-300">Vault Passphrase</label>
                  <input id="vault-passphrase" type="password" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off">
                </div>
                <div>
                  <label for="vault-passphrase-confirm" class="block text-sm font-medium text-zinc-300">Confirm Passphrase</label>
                  <input id="vault-passphrase-confirm" type="password" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off">
                </div>
                <div id="passphrase-strength" class="text-xs text-zinc-400">Strength: unknown</div>
                <div class="text-xs text-amber-300">If you forget your passphrase, your secrets cannot be recovered. You will need to re-enter your credentials.</div>
                <div class="text-xs text-amber-300">Short PINs only protect against casual access. Use a longer passphrase for stronger protection.</div>
              </div>
              <button id="vault-reset-btn" type="button" class="px-2 py-1 text-xs text-white bg-red-700 rounded-md hover:bg-red-800 border border-red-500">Forget this device</button>
            </div>
            <div>
              <label for="sync-exclusions" class="block text-sm font-medium text-zinc-300">Exclusions (Comma separated)</label>
              <input id="sync-exclusions" name="sync-exclusions" type="text" value="${
                localStorage.getItem("tcs_sync-exclusions") || ""
              }" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" placeholder="e.g., my-setting, another-setting" autocomplete="off">
            </div>
          </div>
        </div>

        <!-- Deleted Items (Tombstones) Section -->
        <div class="mt-4 bg-zinc-800 px-3 py-2 rounded-lg border border-zinc-700">
          <div class="flex items-center justify-between mb-2 cursor-pointer select-none" id="tombstones-header">
            <label class="block text-sm font-medium text-zinc-300">Recently Deleted Items</label>
            <div class="flex items-center gap-1">
              <svg id="tombstones-chevron" class="w-4 h-4 text-zinc-400 transform transition-transform duration-200" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"></path></svg>
            </div>
          </div>
          <div id="tombstones-content" class="space-y-2 hidden">
            <div class="text-xs text-zinc-400 mb-2">Items deleted within the last 30 days are shown here. You can restore them or permanently delete them.</div>
            <div class="max-h-56 overflow-y-auto border border-zinc-700 rounded-md">
              <table class="w-full text-xs text-zinc-300">
                <thead class="sticky top-0 bg-zinc-700">
                  <tr class="bg-zinc-700">
                    <th class="p-2 w-8 bg-zinc-700"><input type="checkbox" id="tombstone-select-all" class="h-4 w-4"></th>
                    <th class="p-2 text-left bg-zinc-700">Item</th>
                    <th class="p-2 text-left bg-zinc-700">Deleted Detected</th>
                    <th class="p-2 w-12 bg-zinc-700">Actions</th>
                  </tr>
                </thead>
                <tbody id="tombstone-list-body">
                  <!-- Tombstone rows will be injected here by JavaScript -->
                </tbody>
              </table>
            </div>
            <div class="flex justify-between items-center pt-2">
              <button id="undo-selected-btn" class="px-2 py-1.5 text-sm text-white bg-green-600 rounded-md hover:bg-green-700 disabled:bg-gray-500 disabled:cursor-not-allowed" disabled>Restore Selected</button>
              <button id="refresh-tombstones-btn" class="p-1.5 text-white bg-green-600 rounded-md hover:bg-green-700 disabled:bg-green-500 disabled:cursor-not-allowed transition-colors duration-200" title="Refresh list">
                <svg id="tombstone-refresh-icon" class="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15"></path></svg>
                <svg id="tombstone-checkmark-icon" class="w-4 h-4 hidden" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M5 13l4 4L19 7"></path></svg>
              </button>
            </div>
          </div>
        </div>

        <!-- Actions & Footer -->
        <div class="flex items-center justify-end mb-4 space-x-2 mt-4">
          <span class="text-sm text-zinc-400">Console Logging</span>
          <input type="checkbox" id="console-logging-toggle" class="h-4 w-4 text-blue-600 focus:ring-blue-500 border-gray-300 rounded cursor-pointer">
        </div>
        <div class="flex justify-between space-x-2 mt-4">
          <button id="save-settings" class="inline-flex items-center px-3 py-1.5 border border-transparent text-sm font-medium rounded-md shadow-sm text-white bg-blue-600 hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-blue-500 disabled:bg-gray-500 disabled:cursor-default transition-colors">Save</button>
          <div class="flex space-x-2">
            <button id="sync-now" class="inline-flex items-center px-2 py-1 border border-transparent text-sm font-medium rounded-md shadow-sm text-white bg-green-600 hover:bg-green-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-green-500 disabled:bg-gray-500 disabled:cursor-default transition-colors" ${
              this.noSyncMode ? "disabled" : ""
            }>${this.noSyncMode ? "Sync Off" : "Sync"}</button>
            <button id="create-snapshot" class="inline-flex items-center px-2 py-1 border border-transparent text-sm font-medium rounded-md shadow-sm text-white bg-blue-600 hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-blue-500 disabled:bg-gray-500 disabled:cursor-default transition-colors" ${
              !this.isSnapshotAvailable() ? "disabled" : ""
            }>Snapshot</button>
            <button id="close-modal" class="inline-flex items-center px-2 py-1 border border-transparent text-sm font-medium rounded-md shadow-sm text-white bg-red-600 hover:bg-red-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-red-500">Close</button>
          </div>
        </div>
        <div class="text-center mt-4"><span id="last-sync-msg" class="text-zinc-400">${
          this.noSyncMode
            ? "NoSync Mode: Automatic sync operations disabled"
            : !this.autoSyncEnabled
              ? "Auto-Sync Disabled: Manual sync operations only"
              : ""
        }</span></div>
        <div id="action-msg" class="text-center text-zinc-400"></div>
      </div>
      
      <!-- Modal Footer (Fixed) -->
      <div class="cloud-sync-modal-footer">
        <div class="modal-footer text-center text-xs text-zinc-500">
          ${this.footerHTML}
        </div>
      </div>
    </div>`;
  }

  setupModalEventListeners(modal, overlay) {
    const closeModalHandler = () => this.closeModal(overlay);
    const saveSettingsHandler = () => this.saveSettings(modal);
    const createSnapshotHandler = () => this.createSnapshot();
    const handleSyncNowHandler = () => this.handleSyncNow(modal);
    const consoleLoggingHandler = (e) =>
      this.logger.setEnabled(e.target.checked);
    const autoSyncToggleHandler = (e) => {
      this.setAutoSyncEnabled(e.target.checked);
      // Update the status message
      const statusMsg = modal.querySelector("#last-sync-msg");
      if (statusMsg) {
        if (e.target.checked) {
          statusMsg.textContent = "";
        } else {
          statusMsg.textContent =
            "Auto-Sync Disabled: Manual sync operations only";
        }
      }
    };

    overlay.addEventListener("click", closeModalHandler);
    modal.addEventListener("click", (e) => e.stopPropagation());
    modal
      .querySelector("#close-modal")
      .addEventListener("click", closeModalHandler);
    modal
      .querySelector("#save-settings")
      .addEventListener("click", saveSettingsHandler);
    modal
      .querySelector("#create-snapshot")
      .addEventListener("click", createSnapshotHandler);
    modal
      .querySelector("#sync-now")
      .addEventListener("click", handleSyncNowHandler);
    modal
      .querySelector("#console-logging-toggle")
      .addEventListener("change", consoleLoggingHandler);
    modal
      .querySelector("#auto-sync-toggle")
      .addEventListener("change", autoSyncToggleHandler);

    this.setupAccordion(modal);

    const storageSelect = modal.querySelector("#storage-type-select");
    const providerUIContainer = modal.querySelector(
      "#provider-settings-container",
    );
    const persistenceSelect = modal.querySelector("#secret-persistence");
    const passphraseContainer = modal.querySelector("#passphrase-container");
    const passphraseInput = modal.querySelector("#vault-passphrase");
    const passphraseConfirmInput = modal.querySelector(
      "#vault-passphrase-confirm",
    );
    const passphraseStrength = modal.querySelector("#passphrase-strength");
    const vaultResetBtn = modal.querySelector("#vault-reset-btn");

    this.providerRegistry.forEach((providerClass, typeName) => {
      const option = document.createElement("option");
      option.value = typeName;
      option.textContent = providerClass.displayName;
      storageSelect.appendChild(option);
    });
    storageSelect.value = this.config.get("storageType") || "s3";

    const updateProviderUI = () => {
      const selectedType = storageSelect.value;
      const ProviderClass = this.providerRegistry.get(selectedType);

      if (ProviderClass) {
        const { html, setupEventListeners } =
          ProviderClass.getConfigurationUI();
        providerUIContainer.innerHTML = html;
        setupEventListeners(
          providerUIContainer,
          this.storageService,
          this.config,
          this.logger,
        );
      } else {
        providerUIContainer.innerHTML = "";
      }

      const isConfigured = this.storageService?.isConfigured();
      modal.querySelector("#force-import-btn").disabled = !isConfigured;
      modal.querySelector("#force-export-btn").disabled = !isConfigured;
    };

    storageSelect.addEventListener("change", updateProviderUI);
    updateProviderUI();

    const updatePassphraseVisibility = () => {
      const mode = persistenceSelect?.value;
      if (passphraseContainer) {
        passphraseContainer.classList.toggle(
          "hidden",
          mode !== "device+passphrase",
        );
      }
    };

    const strengthMeter = (value) => {
      if (!passphraseStrength) return;
      const lengthScore = Math.min(value.length / 4, 4);
      const varietyScore = [/[a-z]/, /[A-Z]/, /[0-9]/, /[^A-Za-z0-9]/].reduce(
        (acc, regex) => (regex.test(value) ? acc + 1 : acc),
        0,
      );
      const score = lengthScore + varietyScore;
      let label = "weak";
      let color = "text-red-300";
      if (score > 5) {
        label = "strong";
        color = "text-green-300";
      } else if (score > 3) {
        label = "medium";
        color = "text-amber-300";
      }
      passphraseStrength.textContent = `Strength: ${label}`;
      passphraseStrength.className = `text-xs ${color}`;
    };

    const handlePassphraseInput = (e) => strengthMeter(e.target.value || "");

    if (persistenceSelect) {
      persistenceSelect.addEventListener("change", updatePassphraseVisibility);
      updatePassphraseVisibility();
    }
    if (passphraseInput) {
      passphraseInput.addEventListener("input", handlePassphraseInput);
    }
    const vaultResetHandler = async () => {
      if (
        confirm(
          "Reset secure vault on this device? You will need to re-enter your credentials.",
        )
      ) {
        await this.config.secretVault.resetVault();
        this.config.setSecretPersistenceMode("session");
        alert(
          "Vault reset. Secrets will be kept only for this session until you reconfigure.",
        );
      }
    };
    if (vaultResetBtn) {
      vaultResetBtn.addEventListener("click", vaultResetHandler);
    }

    const forceExportBtn = modal.querySelector("#force-export-btn");
    const forceImportBtn = modal.querySelector("#force-import-btn");

    const handleForceExport = async () => {
      if (
        !confirm(
          "⚠️ WARNING: This will completely overwrite the data in your cloud storage with the data from THIS BROWSER.\n\nAny changes made on other devices that have not been synced here will be PERMANENTLY LOST.\n\nAre you sure you want to proceed?",
        )
      )
        return;
      const originalText = forceExportBtn.textContent;
      forceExportBtn.disabled = true;
      forceExportBtn.textContent = "Exporting...";
      try {
        await this.syncOrchestrator.forceExportToCloud();
        forceExportBtn.textContent = "Success!";
        alert("Force Export to Cloud completed successfully.");
      } catch (error) {
        forceExportBtn.textContent = "Failed";
        alert(`Force Export failed: ${error.message}`);
      } finally {
        setTimeout(() => {
          forceExportBtn.textContent = originalText;
          forceExportBtn.disabled = false;
          this.loadSyncDiagnostics(modal);
        }, 2000);
      }
    };

    const handleForceImport = async () => {
      if (
        !confirm(
          "⚠️ WARNING: This will completely overwrite the data in THIS BROWSER with the data from your cloud storage.\n\nAny local changes you have made that are not saved in the cloud will be PERMANENTLY LOST. This cannot be undone.\n\nAre you sure you want to proceed?",
        )
      )
        return;
      const originalText = forceImportBtn.textContent;
      forceImportBtn.disabled = true;
      forceImportBtn.textContent = "Importing...";
      try {
        await this.syncOrchestrator.forceImportFromCloud();
        alert(
          "Force Import from Cloud completed successfully. The page will now reload to apply the new data.",
        );
        setTimeout(() => {
          window.location.reload();
        }, 3000);
      } catch (error) {
        forceImportBtn.textContent = "Failed";
        alert(`Force Import failed: ${error.message}`);
        setTimeout(() => {
          forceImportBtn.textContent = originalText;
          forceImportBtn.disabled = false;
          this.loadSyncDiagnostics(modal);
        }, 2000);
      }
    };

    forceExportBtn.addEventListener("click", handleForceExport);
    forceImportBtn.addEventListener("click", handleForceImport);

    const tombstoneTableBody = modal.querySelector("#tombstone-list-body");
    const undoButton = modal.querySelector("#undo-selected-btn");
    const selectAllCheckbox = modal.querySelector("#tombstone-select-all");
    const refreshTombstonesBtn = modal.querySelector("#refresh-tombstones-btn");

    const handleTombstoneTableClick = async (e) => {
      const deleteButton = e.target.closest(".permanent-delete-btn");
      if (!deleteButton) return;

      const itemId = deleteButton.dataset.id;
      if (
        !confirm(
          `⚠️ PERMANENT DELETION\n\nAre you sure you want to permanently delete the item "${itemId}"?\n\nThis cannot be undone.`,
        )
      ) {
        return;
      }

      this.logger.log("start", `Permanently deleting item: ${itemId}`);
      deleteButton.disabled = true;
      try {
        await this.storageService.delete(`items/${itemId}.json`);
        delete this.syncOrchestrator.metadata.items[itemId];
        await this.syncOrchestrator.performFullSync();

        this.logger.log("success", `Permanently deleted ${itemId}`);
        await this.loadTombstoneList(modal);
      } catch (error) {
        alert(`Failed to permanently delete item: ${error.message}`);
        this.logger.log(
          "error",
          `Permanent delete failed for ${itemId}`,
          error,
        );
        deleteButton.disabled = false;
      }
    };

    const handleUndoClick = async () => {
      const selectedCheckboxes = Array.from(
        modal.querySelectorAll(".tombstone-checkbox:checked"),
      );
      const itemIdsToRestore = selectedCheckboxes.map((cb) => cb.dataset.id);

      if (itemIdsToRestore.length === 0) return;

      this.logger.log("start", `Restoring ${itemIdsToRestore.length} items.`);
      undoButton.disabled = true;
      undoButton.textContent = "Restoring...";

      try {
        const restorePromises = itemIdsToRestore.map(async (itemId) => {
          const item = this.syncOrchestrator.metadata.items[itemId];
          if (item && item.deleted) {
            this.logger.log(
              "info",
              `Downloading data for restored item: ${itemId}`,
            );
            const data = await this.storageService.download(
              `items/${itemId}.json`,
            );
            await this.dataService.saveItem(data, item.type, itemId);
            delete item.deleted;
            delete item.deletedAt;
            delete item.tombstoneVersion;
            item.synced = 0;
          }
        });

        await Promise.all(restorePromises);

        await this.syncOrchestrator.syncToCloud();

        this.logger.log(
          "success",
          `Restored ${itemIdsToRestore.length} items successfully.`,
        );
        undoButton.textContent = "Success!";
        undoButton.classList.add("is-success");
        await this.loadTombstoneList(modal);
        await this.loadSyncDiagnostics(modal);

        setTimeout(() => {
          undoButton.textContent = "Restore Selected";
          undoButton.classList.remove("is-success");
          updateRestoreButtonState();
        }, 2000);
      } catch (error) {
        alert(`Failed to restore items: ${error.message}`);
        this.logger.log("error", "Restore operation failed", error);
        undoButton.textContent = "Restore Selected";
        undoButton.disabled = false;
      }
    };

    const updateRestoreButtonState = () => {
      const selectedCount = modal.querySelectorAll(
        ".tombstone-checkbox:checked",
      ).length;
      undoButton.disabled = selectedCount === 0;
    };

    const handleTombstoneCheckboxChange = (e) => {
      if (e.target.classList.contains("tombstone-checkbox")) {
        updateRestoreButtonState();
      }
    };

    const handleSelectAll = () => {
      const checkboxes = modal.querySelectorAll(".tombstone-checkbox");
      checkboxes.forEach((cb) => (cb.checked = selectAllCheckbox.checked));
      updateRestoreButtonState();
    };

    const handleRefreshTombstones = (e) => {
      e.stopPropagation();

      const refreshButton = modal.querySelector("#refresh-tombstones-btn");
      const refreshIcon = modal.querySelector("#tombstone-refresh-icon");
      const checkmarkIcon = modal.querySelector("#tombstone-checkmark-icon");

      if (
        !refreshButton ||
        !refreshIcon ||
        !checkmarkIcon ||
        refreshButton.disabled
      )
        return;

      this.loadTombstoneList(modal);

      refreshButton.disabled = true;
      refreshButton.classList.add("is-refreshing");
      refreshIcon.classList.add("hidden");
      checkmarkIcon.classList.remove("hidden");

      setTimeout(() => {
        refreshButton.classList.remove("is-refreshing");
        refreshIcon.classList.remove("hidden");
        checkmarkIcon.classList.add("hidden");
        refreshButton.disabled = false;
      }, 800);
    };

    if (tombstoneTableBody) {
      tombstoneTableBody.addEventListener("click", handleTombstoneTableClick);
      tombstoneTableBody.addEventListener(
        "change",
        handleTombstoneCheckboxChange,
      );
    }
    if (undoButton) undoButton.addEventListener("click", handleUndoClick);
    if (selectAllCheckbox)
      selectAllCheckbox.addEventListener("change", handleSelectAll);
    if (refreshTombstonesBtn)
      refreshTombstonesBtn.addEventListener("click", handleRefreshTombstones);

    this.modalCleanupCallbacks.push(() => {
      overlay.removeEventListener("click", closeModalHandler);
      modal
        .querySelector("#close-modal")
        ?.removeEventListener("click", closeModalHandler);
      modal
        .querySelector("#save-settings")
        ?.removeEventListener("click", saveSettingsHandler);
      modal
        .querySelector("#create-snapshot")
        ?.removeEventListener("click", createSnapshotHandler);
      modal
        .querySelector("#sync-now")
        ?.removeEventListener("click", handleSyncNowHandler);
      modal
        .querySelector("#console-logging-toggle")
        ?.removeEventListener("change", consoleLoggingHandler);
      storageSelect.removeEventListener("change", updateProviderUI);
      persistenceSelect?.removeEventListener(
        "change",
        updatePassphraseVisibility,
      );
      passphraseInput?.removeEventListener("input", handlePassphraseInput);
      vaultResetBtn?.removeEventListener("click", vaultResetHandler);
      forceExportBtn.removeEventListener("click", handleForceExport);
      forceImportBtn.removeEventListener("click", handleForceImport);

      if (tombstoneTableBody) {
        tombstoneTableBody.removeEventListener(
          "click",
          handleTombstoneTableClick,
        );
        tombstoneTableBody.removeEventListener(
          "change",
          handleTombstoneCheckboxChange,
        );
      }
      if (undoButton) undoButton.removeEventListener("click", handleUndoClick);
      if (selectAllCheckbox)
        selectAllCheckbox.removeEventListener("change", handleSelectAll);
      if (refreshTombstonesBtn)
        refreshTombstonesBtn.removeEventListener(
          "click",
          handleRefreshTombstones,
        );
    });

    modal.querySelector("#console-logging-toggle").checked =
      this.logger.enabled;

    this.populateFormFromUrlParams(modal);
    if (this.isSnapshotAvailable()) {
      this.loadBackupList(modal);
      this.setupBackupListHandlers(modal);
      this.loadSyncDiagnostics(modal);
      this.setupDiagnosticsRefresh(modal);
      this.loadTombstoneList(modal);
    }
  }

  populateFormFromUrlParams(modal) {
    const urlConfig = this.getConfigFromUrlParams();
    if (!urlConfig.hasParams) {
      this.logger.log("info", "No URL config parameters to populate");
      return;
    }
    this.logger.log(
      "info",
      "Populating form with URL parameters",
      urlConfig.config,
    );
    const fieldMap = {
      storageType: "storage-type-select",
      bucketName: "aws-bucket",
      region: "aws-region",
      accessKey: "aws-access-key",
      secretKey: "aws-secret-key",
      endpoint: "aws-endpoint",
      encryptionKey: "encryption-key",
      syncInterval: "sync-interval",
      exclusions: "sync-exclusions",
      googleClientId: "google-client-id",
    };
    let populatedCount = 0;
    for (const [configKey, fieldId] of Object.entries(fieldMap)) {
      const value = urlConfig.config[configKey];
      if (value !== undefined) {
        const field = modal.querySelector(`#${fieldId}`);
        if (field) {
          field.value = value;
          populatedCount++;
          this.logger.log("info", `Populated field ${fieldId} with URL value`);
        }
      }
    }
    if (populatedCount > 0) {
      const actionMsg = modal.querySelector("#action-msg");
      if (actionMsg) {
        actionMsg.textContent = `✨ Auto-populated ${populatedCount} field(s) from URL parameters`;
        actionMsg.style.color = "#22c55e";
        setTimeout(() => {
          actionMsg.textContent = "";
          actionMsg.style.color = "";
        }, 5000);
      }
    }
  }

  handleSyncNow(modal) {
    if (this.noSyncMode) {
      alert(
        "⚠️ Sync operations are disabled in NoSync mode.\n\nTo enable sync operations, remove the ?nosync parameter from the URL and reload the page.",
      );
      return;
    }
    const syncNowButton = modal.querySelector("#sync-now");
    const originalText = syncNowButton.textContent;
    syncNowButton.disabled = true;
    syncNowButton.textContent = "Working...";
    this.operationQueue.add(
      "manual-full-sync",
      async () => {
        this.updateSyncStatus("syncing");
        try {
          await this.syncOrchestrator.performFullSync();
          this.updateSyncStatus("success");
        } catch (e) {
          this.updateSyncStatus("error");
          throw e;
        }
      },
      "high",
    );
    setTimeout(() => {
      syncNowButton.textContent = "Done!";
      setTimeout(() => {
        syncNowButton.textContent = originalText;
        syncNowButton.disabled = false;
      }, 2000);
    }, 1000);
  }

  async loadBackupList(modal) {
    const backupList = modal.querySelector("#backup-files");
    if (!backupList) return;
    backupList.innerHTML = '<option value="">Loading backups...</option>';
    backupList.disabled = true;

    if (!this.isSnapshotAvailable()) {
      backupList.innerHTML =
        '<option value="">Please configure your provider first</option>';
      backupList.disabled = false;
      return;
    }

    try {
      const backups = await this.backupService.loadBackupList();
      backupList.innerHTML = "";
      backupList.disabled = false;
      if (backups.length === 0) {
        const option = document.createElement("option");
        option.value = "";
        option.text = "No backups found";
        backupList.appendChild(option);
      } else {
        backups.forEach((backup) => {
          const option = document.createElement("option");
          option.value = backup.key;
          const total = backup.totalItems ?? "N/A";
          const copied = backup.copiedItems ?? total;
          const suffix = `(${copied}/${total})`;
          let prefix = "";
          if (backup.type === "snapshot") {
            prefix = "📸 ";
          } else if (backup.type === "daily") {
            prefix = "🗓️ ";
          }
          option.text = `${prefix}${
            backup.displayName || backup.name
          } ${suffix}`;
          backupList.appendChild(option);
        });
      }
      this.updateBackupButtonStates(modal);
      backupList.addEventListener("change", () =>
        this.updateBackupButtonStates(modal),
      );
    } catch (error) {
      console.error("Failed to load backup list:", error);
      backupList.innerHTML = '<option value="">Error loading backups</option>';
      backupList.disabled = false;
    }
  }

  updateBackupButtonStates(modal) {
    const backupList = modal.querySelector("#backup-files");
    const selectedValue = backupList.value || "";
    const restoreButton = modal.querySelector("#restore-backup-btn");
    const deleteButton = modal.querySelector("#delete-backup-btn");
    const isSnapshot = selectedValue.includes("s-");
    const isDailyBackup = selectedValue.includes("typingmind-backup-");
    const isChunkedBackup = selectedValue.endsWith("-metadata.json");
    const isMetadataFile = selectedValue === "metadata.json";
    const isItemsFile = selectedValue.startsWith("items/");
    if (restoreButton) {
      const canRestore =
        selectedValue && (isSnapshot || isDailyBackup || isChunkedBackup);
      restoreButton.disabled = !canRestore;
    }
    if (deleteButton) {
      const isProtectedFile = !selectedValue || isMetadataFile || isItemsFile;
      deleteButton.disabled = isProtectedFile;
    }
  }

  setupBackupListHandlers(modal) {
    const restoreButton = modal.querySelector("#restore-backup-btn");
    const deleteButton = modal.querySelector("#delete-backup-btn");
    const backupList = modal.querySelector("#backup-files");
    if (restoreButton) {
      restoreButton.addEventListener("click", async () => {
        const key = backupList.value;
        if (!key) {
          alert("Please select a backup to restore");
          return;
        }
        if (
          confirm(
            "Are you sure you want to restore this backup? This will overwrite your current data.",
          )
        ) {
          try {
            restoreButton.disabled = true;
            restoreButton.textContent = "Restoring...";
            const success = await this.backupService.restoreFromBackup(
              key,
              this.cryptoService,
            );
            if (success) {
              alert("Backup restored successfully! Page will reload.");
              location.reload();
            }
          } catch (error) {
            console.error("Failed to restore backup:", error);
            alert("Failed to restore backup: " + error.message);
            restoreButton.textContent = "Failed";
            setTimeout(() => {
              restoreButton.textContent = "Restore";
              restoreButton.disabled = false;
              this.updateBackupButtonStates(modal);
            }, 2000);
          }
        }
      });
    }
    if (deleteButton) {
      deleteButton.addEventListener("click", async () => {
        const key = backupList.value;
        if (!key) {
          alert("Please select a backup to delete");
          return;
        }
        if (
          confirm(
            "Are you sure you want to delete this backup? This cannot be undone.",
          )
        ) {
          try {
            deleteButton.disabled = true;
            deleteButton.textContent = "Deleting...";
            await this.deleteBackupWithChunks(key);
            await this.loadBackupList(modal);
            deleteButton.textContent = "Deleted!";
            setTimeout(() => {
              deleteButton.textContent = "Delete";
              this.updateBackupButtonStates(modal);
            }, 2000);
          } catch (error) {
            console.error("Failed to delete backup:", error);
            alert("Failed to delete backup: " + error.message);
            deleteButton.textContent = "Failed";
            setTimeout(() => {
              deleteButton.textContent = "Delete";
              deleteButton.disabled = false;
              this.updateBackupButtonStates(modal);
            }, 2000);
          }
        }
      });
    }
  }

  async loadSyncDiagnostics(modal) {
    const diagnosticsBody = modal.querySelector("#sync-diagnostics-body");
    if (!diagnosticsBody) return;
    const overallStatusEl = modal.querySelector("#sync-overall-status");
    const summaryEl = modal.querySelector("#sync-diagnostics-summary");
    const lastSyncEl = modal.querySelector("#sync-diagnostics-last-sync span");
    const setContent = (html) => {
      diagnosticsBody.innerHTML = html;
    };

    if (!this.storageService || !this.storageService.isConfigured()) {
      setContent(
        '<tr><td colspan="2" class="text-center py-2 text-zinc-500">Provider Not Configured</td></tr>',
      );
      if (overallStatusEl) overallStatusEl.textContent = "⚙️";
      if (summaryEl) summaryEl.textContent = "Setup required";
      if (lastSyncEl) lastSyncEl.textContent = "N/A";
      return;
    }

    try {
      const lastSyncTimestamp = this.syncOrchestrator.getLastCloudSync();
      if (lastSyncEl) {
        if (lastSyncTimestamp > 0) {
          const date = new Date(lastSyncTimestamp);
          const day = date.getDate();
          const month = date.toLocaleString("default", { month: "short" });
          const hours = date.getHours().toString().padStart(2, "0");
          const minutes = date.getMinutes().toString().padStart(2, "0");
          lastSyncEl.textContent = `${day} ${month}, ${hours}:${minutes}`;
        } else {
          lastSyncEl.textContent = "Never";
        }
      }

      const diagnosticsData = localStorage.getItem("tcs_sync_diagnostics");
      if (!diagnosticsData) {
        setContent(
          '<tr><td colspan="2" class="text-center py-2 text-zinc-500">No diagnostics data available. Run a sync.</td></tr>',
        );
        if (overallStatusEl) overallStatusEl.textContent = "⚠️";
        if (summaryEl) summaryEl.textContent = "Waiting for first sync";
        return;
      }

      const data = JSON.parse(diagnosticsData);
      const rows = [
        {
          type: "📱 Local Items",
          count: data.localItems || 0,
        },
        {
          type: "📋 Local Metadata",
          count: data.localMetadata || 0,
        },
        {
          type: "☁️ Cloud Metadata",
          count: data.cloudMetadata || 0,
        },
        {
          type: "💬 Chat Sync",
          count: `${data.chatSyncLocal || 0} ⟷ ${data.chatSyncCloud || 0}`,
        },
        {
          type: "⏭️ Skipped Items",
          count: data.excludedItemCount || 0,
        },
      ];

      const tableHTML = rows
        .map(
          (row) => `
    <tr class="hover:bg-zinc-700/30">
      <td class="py-1 px-2">${row.type}</td>
      <td class="text-right py-1 px-2">${row.count}</td>
    </tr>
  `,
        )
        .join("");

      const hasIssues =
        data.localItems !== data.localMetadata ||
        data.localMetadata !== data.cloudMetadata ||
        data.chatSyncLocal !== data.chatSyncCloud;

      const overallStatus = hasIssues ? "⚠️" : "✅";
      const lastUpdated = new Date(data.timestamp || 0).toLocaleTimeString();
      const summaryText = `Updated: ${lastUpdated}`;

      if (overallStatusEl) overallStatusEl.textContent = overallStatus;
      if (summaryEl) summaryEl.textContent = summaryText;
      setContent(tableHTML);
    } catch (error) {
      console.error("Failed to load sync diagnostics:", error);
      setContent(
        '<tr><td colspan="2" class="text-center py-2 text-red-400">Error loading diagnostics from storage</td></tr>',
      );
      if (overallStatusEl) overallStatusEl.textContent = "❌";
      if (summaryEl) summaryEl.textContent = "Error";
      if (lastSyncEl) lastSyncEl.textContent = "Error";
    }
  }

  setupDiagnosticsRefresh(modal) {
    const refreshButton = modal.querySelector("#sync-diagnostics-refresh");
    const refreshIcon = modal.querySelector("#refresh-icon");
    const checkmarkIcon = modal.querySelector("#checkmark-icon");

    if (!refreshButton || !refreshIcon || !checkmarkIcon) return;

    const refreshHandler = (e) => {
      e.stopPropagation();

      if (refreshButton.disabled) return;

      this.loadSyncDiagnostics(modal);

      refreshButton.disabled = true;
      refreshButton.classList.add("is-refreshing");
      refreshIcon.classList.add("hidden");
      checkmarkIcon.classList.remove("hidden");

      setTimeout(() => {
        refreshButton.classList.remove("is-refreshing");
        refreshIcon.classList.remove("hidden");
        checkmarkIcon.classList.add("hidden");
        refreshButton.disabled = false;
      }, 600);
    };

    refreshButton.addEventListener("click", refreshHandler);

    this.modalCleanupCallbacks.push(() => {
      if (refreshButton) {
        refreshButton.removeEventListener("click", refreshHandler);
      }
    });
  }

  closeModal(overlay) {
    this.diagnosticsExpanded = false;
    this.backupsExpanded = false;
    this.providerExpanded = false;
    this.commonExpanded = false;
    this.modalCleanupCallbacks.forEach((cleanup) => {
      try {
        cleanup();
      } catch (error) {
        this.logger.log("warning", "Error during modal cleanup", error.message);
      }
    });
    this.modalCleanupCallbacks = [];
    if (overlay) overlay.remove();
  }

  async saveSettings(modal) {
    const storageType = modal.querySelector("#storage-type-select").value;
    const persistence =
      modal.querySelector("#secret-persistence")?.value || "session";
    const passphrase =
      modal.querySelector("#vault-passphrase")?.value?.trim() || "";
    const passphraseConfirm =
      modal.querySelector("#vault-passphrase-confirm")?.value?.trim() || "";

    const newConfig = {
      storageType: storageType,
      syncInterval: parseInt(modal.querySelector("#sync-interval").value) || 15,
      encryptionKey: modal.querySelector("#encryption-key").value.trim(),
    };

    const providerContainer = modal.querySelector(
      "#provider-settings-container",
    );
    if (storageType === "s3") {
      newConfig.bucketName = providerContainer
        .querySelector("#aws-bucket")
        .value.trim();
      newConfig.region = providerContainer
        .querySelector("#aws-region")
        .value.trim();
      newConfig.accessKey = providerContainer
        .querySelector("#aws-access-key")
        .value.trim();
      newConfig.secretKey = providerContainer
        .querySelector("#aws-secret-key")
        .value.trim();
      newConfig.endpoint = providerContainer
        .querySelector("#aws-endpoint")
        .value.trim();
    } else if (storageType === "googleDrive") {
      newConfig.googleClientId = providerContainer
        .querySelector("#google-client-id")
        .value.trim();
    }

    const exclusions = modal.querySelector("#sync-exclusions").value;

    if (newConfig.syncInterval < 15) {
      alert("Sync interval must be at least 15 seconds");
      return;
    }
    if (!newConfig.encryptionKey) {
      alert("Encryption key is a mandatory shared setting.");
      return;
    }
    if (persistence === "device+passphrase") {
      if (!passphrase) {
        alert("Passphrase is required when choosing passphrase protection.");
        return;
      }
      if (passphrase !== passphraseConfirm) {
        alert("Passphrase confirmation does not match.");
        return;
      }
      if (passphrase.length < 6) {
        const cont = confirm(
          "Passphrase looks weak. Short PINs only protect against casual access. Continue?",
        );
        if (!cont) return;
      }
    }

    const saveButton = modal.querySelector("#save-settings");
    const actionMsg = modal.querySelector("#action-msg");
    saveButton.disabled = true;
    saveButton.textContent = "Verifying...";
    actionMsg.textContent = "Verifying provider credentials...";
    actionMsg.style.color = "#3b82f6";

    const previousMode = this.config.getSecretPersistenceMode();

    try {
      Object.keys(newConfig).forEach((key) => {
        if (!this.config.secretKeys?.has(key)) {
          this.config.set(key, newConfig[key]);
        }
      });
      localStorage.setItem("tcs_sync-exclusions", exclusions);
      this.config.reloadExclusions();

      // Persist secrets explicitly
      if (storageType === "s3") {
        await this.config.setSecret("accessKey", newConfig.accessKey);
        await this.config.setSecret("secretKey", newConfig.secretKey);
      }
      await this.config.setSecret("encryptionKey", newConfig.encryptionKey);
      if (storageType === "googleDrive") {
        this.config.set("googleClientId", newConfig.googleClientId || "");
      }

      const migrateOpts =
        persistence === "device+passphrase" ? { passphrase } : {};
      await this.config.secretVault.migrateSecrets(persistence, migrateOpts);

      // Ensure session is hydrated for downstream synchronous consumers
      await this.config.initializeSecrets(passphrase || undefined);

      const ProviderClass = this.providerRegistry.get(storageType);
      if (!ProviderClass) {
        throw new Error(`Cannot verify unknown storage type: ${storageType}`);
      }

      this.storageService = new ProviderClass(
        this.config,
        this.cryptoService,
        this.logger,
      );

      if (!this.storageService.isConfigured()) {
        throw new Error(
          "Please fill in all required fields for the selected provider.",
        );
      }

      await this.storageService.initialize();
      await this.storageService.verify();

      actionMsg.textContent =
        "✅ Credentials verified! Saving configuration...";
      actionMsg.style.color = "#22c55e";

      this.config.save();

      this.logger.log(
        "success",
        "Configuration saved. Reloading app to apply changes...",
      );
      actionMsg.textContent = "✅ Saved! Page will now reload.";

      setTimeout(() => {
        window.location.reload();
      }, 1500);
    } catch (error) {
      if (error instanceof VaultError) {
        let msg = "";
        switch (error.code) {
          case "UNAVAILABLE":
            msg =
              "Secure storage is unavailable on this browser (e.g., Private Browsing). Secrets will only be kept for this session.";
            break;
          case "UNAVAILABLE_DEVICE_KEY_STORAGE":
            msg =
              "This browser cannot store the device key. Try passphrase mode or session-only.";
            break;
          case "BAD_PASSPHRASE":
            msg = "Incorrect passphrase. Try again.";
            break;
          case "LOCKED":
            msg = "Vault is temporarily locked due to repeated failures.";
            break;
          case "CORRUPTED":
          case "OUT_OF_SYNC":
            msg =
              "Vault looks corrupted or out of sync. Reset vault and re-enter credentials.";
            break;
          case "MIGRATION_FAILED":
            msg = "Migration failed; your previous mode remains active.";
            break;
          default:
            msg = error.message || "Vault error";
        }
        this.logger.log("error", msg, error);
        actionMsg.textContent = `❌ ${msg}`;
      } else {
        this.logger.log("error", "Credential verification failed", error);
        actionMsg.textContent = `❌ Verification failed: ${error.message}`;
      }
      if (
        previousMode &&
        this.config.getSecretPersistenceMode() !== previousMode &&
        error instanceof VaultError
      ) {
        this.config.setSecretPersistenceMode(previousMode);
      }
      actionMsg.style.color = "#ef4444";
      saveButton.disabled = false;
      saveButton.textContent = "Save";
    }
  }

  async createSnapshot() {
    if (!this.isSnapshotAvailable()) {
      alert(
        "⚠️ Snapshot Unavailable\n\nPlease configure and save your storage provider settings first.",
      );
      return;
    }
    const name = prompt("Enter snapshot name:");
    if (!name) return;
    const modal = document.querySelector(".cloud-sync-modal");
    const snapshotButton = modal?.querySelector("#create-snapshot");
    if (snapshotButton) {
      const originalText = snapshotButton.textContent;
      snapshotButton.disabled = true;
      snapshotButton.textContent = "In Progress...";
      try {
        await this.backupService.createSnapshot(name);
        snapshotButton.textContent = "Success!";
        await this.loadBackupList(modal);
        setTimeout(() => {
          snapshotButton.textContent = originalText;
          snapshotButton.disabled = false;
        }, 2000);
        alert("Snapshot created successfully!");
      } catch (error) {
        this.logger.log("error", "Failed to create snapshot", error.message);
        snapshotButton.textContent = "Failed";
        setTimeout(() => {
          snapshotButton.textContent = originalText;
          snapshotButton.disabled = false;
        }, 2000);
        alert("Failed to create snapshot: " + error.message);
      }
    } else {
      try {
        await this.backupService.createSnapshot(name);
        alert("Snapshot created successfully!");
      } catch (error) {
        this.logger.log("error", "Failed to create snapshot", error.message);
        alert("Failed to create snapshot: " + error.message);
      }
    }
  }

  async deleteBackupWithChunks(key) {
    this.logger.log("start", `Deleting backup with manifest key: ${key}`);
    if (!key.endsWith("/backup-manifest.json")) {
      this.logger.log(
        "error",
        `Invalid backup key format for deletion: ${key}`,
      );
      throw new Error("Invalid backup key format.");
    }
    try {
      const backupFolder = key.replace("/backup-manifest.json", "");
      this.logger.log("info", `Deleting backup folder: ${backupFolder}`);
      await this.storageService.deleteFolder(backupFolder);
      await this.backupService._removeBackupFromIndex(key);
      this.logger.log(
        "success",
        `Successfully deleted server-side backup: ${backupFolder}`,
      );
    } catch (error) {
      this.logger.log("error", `Failed to delete backup ${key}`, error);
      throw error;
    }
  }

  startAutoSync() {
    if (this.autoSyncInterval) clearInterval(this.autoSyncInterval);

    // Check if auto-sync is disabled
    if (!this.autoSyncEnabled) {
      this.logger.log(
        "info",
        "Auto-sync is disabled, skipping interval creation",
      );
      return;
    }

    const interval = Math.max(this.config.get("syncInterval") * 1000, 15000);

    this.autoSyncInterval = setInterval(async () => {
      if (
        this.storageService &&
        this.storageService.isConfigured() &&
        !this.syncOrchestrator.syncInProgress
      ) {
        this.updateSyncStatus("syncing");
        try {
          const backupWasPerformed =
            await this.backupService.checkAndPerformDailyBackup();
          if (!backupWasPerformed) {
            await this.syncOrchestrator.performFullSync();
          }

          this.updateSyncStatus("success");
        } catch (error) {
          this.logger.log(
            "error",
            "Auto-sync/backup cycle failed",
            error.message,
          );
          this.updateSyncStatus("error");
        }
      }
    }, interval);

    this.logger.log("info", "Auto-sync and daily backup check started");
  }

  async getCloudMetadata() {
    return this.syncOrchestrator.getCloudMetadata();
  }

  cleanup() {
    this.logger.log("info", "🧹 Starting comprehensive cleanup");
    if (this.autoSyncInterval) {
      clearInterval(this.autoSyncInterval);
      this.autoSyncInterval = null;
    }
    this.modalCleanupCallbacks.forEach((cleanup) => {
      try {
        cleanup();
      } catch (error) {
        console.warn("Modal cleanup error:", error);
      }
    });
    this.modalCleanupCallbacks = [];
    this.eventListeners.forEach(({ element, event, handler }) => {
      try {
        element.removeEventListener(event, handler);
      } catch (error) {
        console.warn("Event listener cleanup error:", error);
      }
    });
    this.eventListeners = [];

    const existingModal = document.querySelector(".cloud-sync-modal");
    if (existingModal) {
      existingModal.closest(".modal-overlay")?.remove();
    }

    this.operationQueue?.cleanup();
    this.dataService?.cleanup();
    this.cryptoService?.cleanup();
    this.syncOrchestrator?.cleanup();

    this.logger.log("success", "✅ Cleanup completed");
    this.config = null;
    this.dataService = null;
    this.cryptoService = null;
    this.storageService = null;
    this.syncOrchestrator = null;
    this.backupService = null;
    this.operationQueue = null;
    this.logger = null;
    this.leaderElection?.cleanup();
    this.leaderElection = null;
  }

  async runLeaderTasks() {
    if (!this.noSyncMode && this.storageService.isConfigured()) {
      // Only run initial sync if auto-sync is enabled
      if (!this.autoSyncEnabled) {
        this.logger.log(
          "info",
          "Auto-sync is disabled, skipping initial sync on load",
        );
        return;
      }

      this.updateSyncStatus("syncing");
      try {
        await this.syncOrchestrator.performFullSync();
        this.startAutoSync();

        this.updateSyncStatus("success");
        this.logger.log("success", "Cloud Sync initialized on leader tab.");
      } catch (error) {
        this.logger.log(
          "error",
          "Initial sync failed on leader tab",
          error.message,
        );
        this.updateSyncStatus("error");
      }
    }
  }

  async loadTombstoneList(modal) {
    const tableBody = modal.querySelector("#tombstone-list-body");
    const undoButton = modal.querySelector("#undo-selected-btn");
    if (!tableBody || !undoButton) return;

    tableBody.innerHTML =
      '<tr><td colspan="4" class="p-4 text-center text-zinc-500">Loading deleted items...</td></tr>';
    undoButton.disabled = true;

    if (!this.storageService || !this.storageService.isConfigured()) {
      tableBody.innerHTML =
        '<tr><td colspan="4" class="p-4 text-center text-zinc-500">Provider Not Configured</td></tr>';
      return;
    }

    try {
      const tombstones = Object.entries(this.syncOrchestrator.metadata.items)
        .filter(([key, item]) => item.deleted)
        .sort((a, b) => b[1].deleted - a[1].deleted);

      if (tombstones.length === 0) {
        tableBody.innerHTML =
          '<tr><td colspan="4" class="p-4 text-center text-zinc-500">No recently deleted items found.</td></tr>';
        return;
      }

      tableBody.innerHTML = "";

      for (const [itemId, itemData] of tombstones) {
        const row = document.createElement("tr");
        row.className = "border-t border-zinc-700 hover:bg-zinc-700/50";

        row.innerHTML = `
              <td class="p-2 text-center"><input type="checkbox" class="tombstone-checkbox h-4 w-4" data-id="${itemId}"></td>
              <td class="p-2 font-mono">${itemId}</td>
              <td class="p-2">${new Date(itemData.deleted).toLocaleString()}</td>
              <td class="p-2 text-center">
                  <button class="permanent-delete-btn p-1 text-red-400 hover:text-red-300" data-id="${itemId}" title="Permanently Delete Now">
                      <svg class="w-4 h-4" fill="currentColor" viewBox="0 0 20 20"><path fill-rule="evenodd" d="M9 2a1 1 0 00-.894.553L7.382 4H4a1 1 0 000 2v10a2 2 0 002 2h8a2 2 0 002-2V6a1 1 0 100-2h-3.382l-.724-1.447A1 1 0 0011 2H9zM7 8a1 1 0 012 0v6a1 1 0 11-2 0V8zm5-1a1 1 0 00-1 1v6a1 1 0 102 0V8a1 1 0 00-1-1z" clip-rule="evenodd"></path></svg>
                  </button>
              </td>
          `;
        tableBody.appendChild(row);
      }
    } catch (error) {
      tableBody.innerHTML = `<tr><td colspan="4" class="p-4 text-center text-red-400">Error loading items: ${error.message}</td></tr>`;
      this.logger.log("error", "Failed to load tombstone list", error);
    }
  }
}

if (window.typingMindCloudSync) {
} else {
  window.typingMindCloudSync = true;

  const styleSheet = document.createElement("style");
  styleSheet.textContent =
    '.modal-overlay { position: fixed; top: 0; left: 0; right: 0; bottom: 0; background-color: rgba(0, 0, 0, 0.6); backdrop-filter: blur(4px); z-index: 99999; display: flex; align-items: center; justify-content: center; padding: 1rem; overflow-y: auto; } #sync-status-dot { position: absolute; top: -0.15rem; right: -0.6rem; width: 0.625rem; height: 0.625rem; border-radius: 9999px; } .cloud-sync-modal { width: 100%; max-width: 32rem; max-height: 90vh; background-color: rgb(39, 39, 42); color: white; border-radius: 0.5rem; padding: 0; border: 1px solid rgba(255, 255, 255, 0.1); box-shadow: 0 20px 25px -5px rgba(0, 0, 0, 0.3); display: flex; flex-direction: column; } .cloud-sync-modal > div { display: flex; flex-direction: column; height: 100%; } .cloud-sync-modal-header { padding: 1rem; padding-bottom: 0.75rem; flex-shrink: 0; } .cloud-sync-modal-content { padding: 0 1rem; flex: 1; overflow-y: auto; } .cloud-sync-modal-footer { padding: 1rem; padding-top: 0.75rem; flex-shrink: 0; } .cloud-sync-modal input, .cloud-sync-modal select { background-color: rgb(63, 63, 70); border: 1px solid rgb(82, 82, 91); color: white; } .cloud-sync-modal input:focus, .cloud-sync-modal select:focus { border-color: rgb(59, 130, 246); outline: none; box-shadow: 0 0 0 2px rgba(59, 130, 246, 0.2); } .cloud-sync-modal button:disabled { background-color: rgb(82, 82, 91); cursor: not-allowed; opacity: 0.5; } .cloud-sync-modal .bg-zinc-800 { border: 1px solid rgb(82, 82, 91); } .cloud-sync-modal input[type=\"checkbox\"] { accent-color: rgb(59, 130, 246); } .cloud-sync-modal input[type=\"checkbox\"]:checked { background-color: rgb(59, 130, 246); border-color: rgb(59, 130, 246); } #sync-diagnostics-table { font-size: 0.75rem; } #sync-diagnostics-table th { background-color: rgb(82, 82, 91); font-weight: 600; } #sync-diagnostics-table tr:hover { background-color: rgba(63, 63, 70, 0.5); } #sync-diagnostics-header { padding: 0.5rem; margin: -0.5rem; border-radius: 0.375rem; transition: background-color 0.2s ease; -webkit-tap-highlight-color: transparent; min-height: 44px; display: flex; align-items: center; } #sync-diagnostics-header:hover { background-color: rgba(63, 63, 70, 0.5); } #sync-diagnostics-header:active { background-color: rgba(63, 63, 70, 0.8); } #sync-diagnostics-chevron, #sync-diagnostics-refresh { transition: transform 0.3s ease; } #sync-diagnostics-content { animation: slideDown 0.2s ease-out; } @keyframes slideDown { from { opacity: 0; max-height: 0; } to { opacity: 1; max-height: 300px; } } @media (max-width: 640px) { #sync-diagnostics-table { font-size: 0.7rem; } #sync-diagnostics-table th, #sync-diagnostics-table td { padding: 0.5rem 0.25rem; } .cloud-sync-modal { margin: 0.5rem; } } .modal-footer a { color: #60a5fa; text-decoration: none; transition: color 0.2s ease-in-out; line-height: 3em;} .modal-footer a:hover { color: #93c5fd; text-decoration: underline; } #sync-diagnostics-refresh.is-refreshing { background-color: #16a34a; } #refresh-tombstones-btn.is-refreshing { background-color: #16a34a; } #undo-selected-btn:disabled.is-success { background-color: #16a34a; }';
  document.head.appendChild(styleSheet);
  const app = new CloudSyncApp();
  app.registerProvider("s3", S3Service);
  app.registerProvider("googleDrive", GoogleDriveService);
  app.initialize();
  window.cloudSyncApp = app;
  const cleanupHandler = () => {
    try {
      app?.cleanup();
    } catch (error) {
      console.warn("Cleanup error:", error);
    }
  };
  const visibilityChangeHandler = () => {
    if (document.hidden) {
      try {
        if (app?.operationQueue) {
          app.operationQueue.cleanupStaleOperations(Date.now());
        }
        if (app?.cryptoService) {
          app.cryptoService.cleanupKeyCache();
        }
      } catch (error) {
        console.warn("Visibility change cleanup error:", error);
      }
    }
  };
  window.addEventListener("beforeunload", cleanupHandler, { passive: true });
  window.addEventListener("unload", cleanupHandler, { passive: true });
  window.addEventListener("pagehide", cleanupHandler, { passive: true });
  document.addEventListener("visibilitychange", visibilityChangeHandler, {
    passive: true,
  });
  window.addEventListener(
    "error",
    (event) => {
      if (
        event.error?.message?.includes("memory") ||
        event.error?.message?.includes("heap")
      ) {
        console.warn(
          "🚨 Potential memory-related error detected:",
          event.error,
        );
        window.forceMemoryCleanup?.();
      }
    },
    { passive: true },
  );
  window.createTombstone = (itemId, type, source = "manual") => {
    if (app?.dataService) {
      return app.dataService.createTombstone(itemId, type, source);
    }
    return null;
  };
  window.getTombstones = () => {
    if (app?.dataService) {
      return Array.from(app.dataService.getAllTombstones().entries());
    }
    return [];
  };
  window.getMemoryStats = () => {
    if (app) {
      return {
        knownItems: app.dataService?.knownItems?.size || 0,
        operationQueue: app.operationQueue?.size() || 0,
        eventListeners: app.eventListeners?.length || 0,
        modalCallbacks: app.modalCleanupCallbacks?.length || 0,
      };
    }
    return {};
  };
  window.estimateBackupSize = async () => {
    if (app?.backupService && app?.dataService) {
      const { totalSize, itemCount } = await app.dataService.estimateDataSize();
      const chunkLimit = 100 * 1024 * 1024;
      const willUseChunks = totalSize > chunkLimit;
      const willUseStreaming = totalSize > app.dataService.memoryThreshold;
      return {
        estimatedSize: totalSize,
        formattedSize: app.dataService.formatSize(totalSize),
        itemCount: itemCount,
        chunkLimit: chunkLimit,
        formattedChunkLimit: app.dataService.formatSize(chunkLimit),
        memoryThreshold: app.dataService.memoryThreshold,
        formattedMemoryThreshold: app.dataService.formatSize(
          app.dataService.memoryThreshold,
        ),
        willUseChunks: willUseChunks,
        willUseStreaming: willUseStreaming,
        backupMethod: "server-side",
        processingMethod: willUseStreaming ? "streaming" : "in-memory",
        compressionNote: "Size shown is before encryption/compression.",
      };
    }
    return { error: "Services not available" };
  };
  window.getMemoryDiagnostics = () => {
    const diagnostics = {
      timestamp: new Date().toISOString(),
      performance: {},
      app: {},
      browser: {},
    };
    try {
      if (performance?.memory) {
        diagnostics.performance = {
          usedJSHeapSize: performance.memory.usedJSHeapSize,
          totalJSHeapSize: performance.memory.totalJSHeapSize,
          jsHeapSizeLimit: performance.memory.jsHeapSizeLimit,
          usedHeapMB: Math.round(
            performance.memory.usedJSHeapSize / 1024 / 1024,
          ),
          totalHeapMB: Math.round(
            performance.memory.totalJSHeapSize / 1024 / 1024,
          ),
          limitHeapMB: Math.round(
            performance.memory.jsHeapSizeLimit / 1024 / 1024,
          ),
          heapUsagePercent: Math.round(
            (performance.memory.usedJSHeapSize /
              performance.memory.jsHeapSizeLimit) *
              100,
          ),
        };
      }
      if (app) {
        diagnostics.app = {
          hasDataService: !!app.dataService,
          hasCryptoService: !!app.cryptoService,
          hasStorageService: !!app.storageService,
          hasSyncOrchestrator: !!app.syncOrchestrator,
          hasBackupService: !!app.backupService,
          hasOperationQueue: !!app.operationQueue,
          operationQueueSize: app.operationQueue?.size() || 0,
          eventListenersCount: app.eventListeners?.length || 0,
          modalCallbacksCount: app.modalCleanupCallbacks?.length || 0,
          cryptoKeyCacheSize: app.cryptoService?.keyCache?.size || 0,
          syncInProgress: app.syncOrchestrator?.syncInProgress || false,
          autoSyncInterval: !!app.autoSyncInterval,
        };
      }
      diagnostics.browser = {
        userAgent: navigator.userAgent,
        language: navigator.language,
        platform: navigator.platform,
        hardwareConcurrency: navigator.hardwareConcurrency,
        cookieEnabled: navigator.cookieEnabled,
        onLine: navigator.onLine,
        doNotTrack: navigator.doNotTrack,
      };
      if (window?.gc || (typeof global !== "undefined" && global?.gc)) {
        diagnostics.performance.gcAvailable = true;
      }
    } catch (error) {
      diagnostics.error = error.message;
    }
    return diagnostics;
  };
  window.forceMemoryCleanup = async () => {
    console.log("🧹 Starting forced memory cleanup...");
    try {
      if (app?.dataService?.forceGarbageCollection) {
        await app.dataService.forceGarbageCollection();
      }
      if (app?.cryptoService?.cleanupKeyCache) {
        app.cryptoService.cleanupKeyCache();
      }
      if (app?.operationQueue?.cleanupStaleOperations) {
        app.operationQueue.cleanupStaleOperations(Date.now());
      }
      const modal = document.querySelector(".cloud-sync-modal");
      if ((modal && !modal.style.display) || modal.style.display !== "none") {
        console.log("Modal is open, skipping DOM cleanup");
      } else {
        const orphanedElements = document.querySelectorAll(
          "[data-temporary='true']",
        );
        orphanedElements.forEach((el) => el.remove());
      }
      if (window?.gc) {
        window.gc();
        console.log("✅ Manual garbage collection triggered");
      } else if (typeof global !== "undefined" && global?.gc) {
        global.gc();
        console.log("✅ Manual garbage collection triggered (global)");
      } else {
        console.log("⚠️ Manual garbage collection not available");
      }
      console.log("✅ Memory cleanup completed");
      return window.getMemoryDiagnostics();
    } catch (error) {
      console.error("❌ Memory cleanup failed:", error);
      return { error: error.message };
    }
  };
}
