export class SyncOrchestrator {
  constructor(
    configManager,
    dataService,
    storageService,
    logger,
    operationQueue = null,
  ) {
    this.config = configManager;
    this.dataService = dataService;
    this.storageService = storageService;
    this.logger = logger;
    this.operationQueue = operationQueue;
    this.metadata = this.loadMetadata();
    this.syncInProgress = false;
    this.autoSyncInterval = null;
  }
  loadMetadata() {
    const stored = localStorage.getItem("tcs_local-metadata");
    const result = stored ? JSON.parse(stored) : { lastSync: 0, items: {} };
    return result;
  }
  saveMetadata() {
    localStorage.setItem("tcs_local-metadata", JSON.stringify(this.metadata));
  }
  getLastCloudSync() {
    const stored = localStorage.getItem("tcs_last-cloud-sync");
    return stored ? parseInt(stored) : 0;
  }
  setLastCloudSync(timestamp) {
    localStorage.setItem("tcs_last-cloud-sync", timestamp.toString());
  }
  getItemSize(data) {
    return JSON.stringify(data).length;
  }

  /**
   * Detects changes between local storage and the last known sync state.
   * This uses a combined strategy:
   * - For CHAT items (key starts with 'CHAT_'): Uses the `updatedAt` timestamp for fast, memory-safe change detection.
   * - For all other items: Uses the original `size`-based comparison.
   * This prevents memory crashes caused by stringifying large chat objects.
   */
  async detectChanges() {
    const changedItems = [];
    const now = Date.now();
    const localItemKeys = await this.dataService.getAllItemKeys();

    this.logger.log(
      "info",
      "🔍 Gathering all local item keys for change detection.",
    );
    this.logger.log("info", `Found ${localItemKeys.size} local item keys.`);

    const { totalSize } = await this.dataService.estimateDataSize();
    const itemsIterator = this.dataService.streamAllItemsInternal();

    for await (const batch of itemsIterator) {
      for (const item of batch) {
        const key = item.id;
        if (typeof key !== "string" || !key) {
          continue;
        }
        const value = item.data;
        const existingItem = this.metadata.items[key];

        if (existingItem?.deleted) {
          continue;
        }

        let hasChanged = false;
        let changeReason = "unknown";
        let itemLastModified;
        let currentSize = 0;

        if (
          key.startsWith("CHAT_") &&
          item.type === "idb" &&
          value?.updatedAt
        ) {
          const rawUpdatedAt = value.updatedAt;
          const rawLastModifiedFromMetadata = existingItem?.lastModified;
          const getNumericTimestamp = (dateValue) => {
            if (typeof dateValue === "number") {
              return dateValue;
            }
            if (!dateValue) {
              return 0;
            }
            const timestamp = new Date(dateValue).getTime();
            return isNaN(timestamp) ? 0 : timestamp;
          };

          const currentTimestamp = getNumericTimestamp(rawUpdatedAt);
          const lastKnownTimestamp = getNumericTimestamp(
            rawLastModifiedFromMetadata,
          );
          itemLastModified = currentTimestamp;

          if (!existingItem) {
            hasChanged = true;
            changeReason = "new-chat";
          } else if (itemLastModified > lastKnownTimestamp) {
            hasChanged = true;
            changeReason = "timestamp";
          } else if (!existingItem.synced || existingItem.synced === 0) {
            hasChanged = true;
            changeReason = "never-synced-chat";
          }
        } else {
          currentSize =
            value instanceof Uint8Array || value instanceof Blob
              ? value.size || value.length
              : this.getItemSize(value);
          itemLastModified = existingItem?.lastModified || 0;

          if (!existingItem) {
            hasChanged = true;
            changeReason = "new";
          } else if (currentSize !== existingItem.size) {
            hasChanged = true;
            changeReason = "size";
            itemLastModified = now;
          } else if (!existingItem.synced || existingItem.synced === 0) {
            hasChanged = true;
            changeReason = "never-synced";
          }
        }

        if (hasChanged) {
          const change = {
            id: key,
            type: item.type,
            lastModified: itemLastModified,
            reason: changeReason,
          };
          if (item.type === "blob" && value instanceof Blob) {
            change.blobType = value.type || "";
          }
          if (currentSize > 0) {
            change.size = currentSize;
          }
          changedItems.push(change);
        }
      }
    }

    for (const [itemId, metadata] of Object.entries(this.metadata.items)) {
      if (metadata.deleted && metadata.deleted > (metadata.synced || 0)) {
        if (
          !changedItems.some(
            (item) => item.id === itemId && item.reason === "tombstone",
          )
        ) {
          changedItems.push({
            id: itemId,
            type: metadata.type,
            deleted: metadata.deleted,
            tombstoneVersion: metadata.tombstoneVersion || 1,
            reason: "tombstone",
          });
        }
      }
    }

    this.logger.log(
      "info",
      "🔍 Checking for items deleted locally by comparing metadata against actual keys...",
    );
    let newlyDeletedCount = 0;
    for (const itemId in this.metadata.items) {
      const metadataItem = this.metadata.items[itemId];

      if (!localItemKeys.has(itemId) && !metadataItem.deleted) {
        this.logger.log(
          "info",
          `⚰️ Detected locally deleted item: ${itemId}. Creating tombstone.`,
        );

        changedItems.push({
          id: itemId,
          type: metadataItem.type || "idb",
          deleted: Date.now(),
          tombstoneVersion: (metadataItem.tombstoneVersion || 0) + 1,
          reason: "detected-deletion",
        });
        newlyDeletedCount++;
      }
    }
    if (newlyDeletedCount > 0) {
      this.logger.log(
        "success",
        `✅ Found ${newlyDeletedCount} newly deleted item(s) to be synced to the cloud.`,
      );
    }

    return { changedItems, hasChanges: changedItems.length > 0 };
  }

  /**
   * Syncs detected changes up to the S3 cloud.
   * After uploading an item, it updates the local metadata:
   * - For CHAT items, it stores the `lastModified` timestamp.
   * - For other items, it stores the `size`.
   */
  async syncToCloud() {
    if (this.syncInProgress) {
      this.logger.log("skip", "Sync to cloud already in progress");
      return;
    }
    this.syncInProgress = true;
    try {
      const { changedItems } = await this.detectChanges();
      if (changedItems.length === 0) {
        this.logger.log("info", "No local items to sync to cloud");
        this.syncInProgress = false;
        return;
      }

      this.logger.log(
        "start",
        `Syncing ${changedItems.length} changed items to cloud...`,
      );

      const cloudMetadata = await this.getCloudMetadata();
      let itemsSynced = 0;

      const uploadPromises = changedItems.map(async (item) => {
        const cloudItem = cloudMetadata.items[item.id];
        if (
          cloudItem &&
          !item.deleted &&
          (cloudItem.lastModified || 0) > (item.lastModified || 0)
        ) {
          this.logger.log(
            "skip",
            `Skipping upload for ${item.id}, cloud version is newer.`,
          );
          this.metadata.items[item.id] = { ...cloudItem };
          return;
        }

        try {
          if (item.deleted || item.reason === "tombstone") {
            const timestamp = Date.now();
            const tombstoneData = {
              deleted: item.deleted || timestamp,
              type: item.type,
              tombstoneVersion: item.tombstoneVersion || 1,
              synced: timestamp,
            };
            this.metadata.items[item.id] = tombstoneData;
            cloudMetadata.items[item.id] = { ...tombstoneData };
            itemsSynced++;
            this.logger.log(
              "info",
              `🗑️ Synced tombstone for "${item.id}" to cloud.`,
            );
          } else {
            let data = await this.dataService.getItem(item.id, item.type);
            const mime =
              item.type === "blob" && data instanceof Blob
                ? data.type
                : item.blobType || "";
            if (item.type === "blob" && data instanceof Blob) {
              data = new Uint8Array(await data.arrayBuffer());
            }
            if (data) {
              const path =
                item.type === "blob"
                  ? `attachments/${item.id}.bin`
                  : `items/${item.id}.json`;

              await this.storageService.upload(path, data, false, item.id);

              const newMetadataEntry = {
                synced: Date.now(),
                type: item.type,
                lastModified: item.lastModified,
              };

              if (item.type === "blob") {
                newMetadataEntry.blobType = mime;
                newMetadataEntry.size = data.length || item.size || 0;
              } else if (!item.id.startsWith("CHAT_")) {
                newMetadataEntry.size = item.size || this.getItemSize(data);
              }

              this.metadata.items[item.id] = newMetadataEntry;
              cloudMetadata.items[item.id] = { ...newMetadataEntry };

              itemsSynced++;
              this.logger.log(
                "info",
                `Synced key "${item.id}" to cloud (reason: ${item.reason}).`,
              );
            }
          }
        } catch (error) {
          this.logger.log(
            "error",
            `Failed to sync key "${item.id}": ${error.message}`,
          );
          throw error;
        }
      });

      await Promise.allSettled(uploadPromises);

      if (itemsSynced > 0) {
        cloudMetadata.lastSync = Date.now();
        await this.storageService.upload(
          "metadata.json",
          cloudMetadata,
          true,
        );
        this.metadata.lastSync = cloudMetadata.lastSync;
        this.setLastCloudSync(cloudMetadata.lastSync);
        this.saveMetadata();
        await this.updateSyncDiagnosticsCache();
        this.logger.log(
          "success",
          `Sync to cloud completed - ${itemsSynced} items processed.`,
        );
      } else {
        this.logger.log(
          "info",
          "Sync to cloud finished, but no new items were uploaded.",
        );
      }
    } catch (error) {
      this.logger.log(
        "error",
        "An error occurred during syncToCloud",
        error.message,
      );
      throw error;
    } finally {
      this.syncInProgress = false;
    }
  }
  async retrySyncTombstone(item) {
    this.logger.log(
      "info",
      `🔄 Retrying tombstone sync for key "${item.id}"`,
    );
    const cloudMetadata = await this.getCloudMetadata();
    const timestamp = Date.now();
    const tombstoneData = {
      deleted: item.deleted || timestamp,
      deletedAt: item.deleted || timestamp,
      type: item.type,
      tombstoneVersion: item.tombstoneVersion || 1,
      synced: timestamp,
    };
    this.metadata.items[item.id] = tombstoneData;
    cloudMetadata.items[item.id] = { ...tombstoneData };
    await this.storageService.upload("metadata.json", cloudMetadata, true);
    this.saveMetadata();
    await this.updateSyncDiagnosticsCache();
    this.logger.log(
      "success",
      `✅ Retry tombstone sync completed for key "${item.id}"`,
    );
  }
  async syncFromCloud() {
    if (this.syncInProgress) {
      this.logger.log("skip", "Sync from cloud already in progress");
      return;
    }
    this.syncInProgress = true;
    try {
      const { metadata: cloudMetadata, etag: cloudMetadataETag } =
        await this.getCloudMetadataWithETag();
      this.logger.log("info", "Downloaded cloud metadata", {
        ETag: cloudMetadataETag,
        lastSync: cloudMetadata.lastSync
          ? new Date(cloudMetadata.lastSync).toISOString()
          : "never",
      });
      let metadataWasPurged = false;
      let purgedCount = 0;
      for (const itemId in cloudMetadata.items) {
        if (this.config.shouldExclude(itemId)) {
          delete cloudMetadata.items[itemId];
          purgedCount++;
        }
      }
      if (purgedCount > 0) {
        this.logger.log(
          "warning",
          `Purged ${purgedCount} newly excluded item(s) from cloud metadata to resolve conflicts.`,
        );
        metadataWasPurged = true;
      }

      const lastMetadataETag = localStorage.getItem("tcs_metadata_etag");
      const hasCloudChanges = cloudMetadataETag !== lastMetadataETag;
      const cloudLastSync = cloudMetadata.lastSync || 0;
      const cloudActiveCount = Object.values(
        cloudMetadata.items || {},
      ).filter((item) => !item.deleted).length;
      const localActiveCount = Object.values(
        this.metadata.items || {},
      ).filter((item) => !item.deleted).length;

      if (
        !hasCloudChanges &&
        cloudActiveCount === localActiveCount &&
        !metadataWasPurged
      ) {
        this.logger.log(
          "info",
          "No cloud changes detected and item count is consistent - skipping item downloads",
        );
        this.metadata.lastSync = cloudLastSync;
        this.setLastCloudSync(cloudLastSync);
        this.saveMetadata();
        this.logger.log("success", "Sync from cloud completed (no changes)");
        return;
      }

      if (hasCloudChanges) {
        this.logger.log(
          "info",
          `Cloud changes detected (ETag mismatch) - proceeding with full sync`,
        );
      } else if (metadataWasPurged) {
        this.logger.log(
          "info",
          `Metadata was purged of excluded items - proceeding to save cleaned state.`,
        );
      } else {
        this.logger.log(
          "warning",
          `Inconsistency detected! Cloud has ${cloudActiveCount} active items, local has ${localActiveCount}. Forcing full sync.`,
        );
      }

      const debugEnabled =
        new URLSearchParams(window.location.search).get("log") === "true";
      if (debugEnabled && cloudMetadata?.items) {
        const cloudItems = Object.keys(cloudMetadata.items);
        const cloudDeleted = cloudItems.filter(
          (id) => cloudMetadata.items[id].deleted,
        ).length;
        const cloudActive = cloudItems.length - cloudDeleted;
        console.log(
          `📊 Cloud Metadata Stats: Total=${cloudItems.length}, Active=${cloudActive}, Deleted=${cloudDeleted}`,
        );
      }

      const itemsToDownload = Object.entries(cloudMetadata.items).filter(
        ([key, cloudItem]) => {
          if (this.config.shouldExclude(key)) {
            return false;
          }
          const localItem = this.metadata.items[key];
          const localTombstone =
            this.dataService.getTombstoneFromStorage(key);
          if (cloudItem.deleted) {
            const cloudVersion = cloudItem.tombstoneVersion || 1;
            const localMetadataVersion = localItem?.deleted
              ? localItem.tombstoneVersion || 1
              : 0;
            const localStorageVersion = localTombstone?.tombstoneVersion || 0;
            const localVersion = Math.max(
              localMetadataVersion,
              localStorageVersion,
            );
            return cloudVersion > localVersion;
          }
          if (localItem?.deleted) {
            return (cloudItem.lastModified || 0) > localItem.deleted;
          }
          if (!localItem) {
            return true;
          }
          const cloudTimestamp = new Date(
            cloudItem.lastModified || 0,
          ).getTime();
          const localTimestamp = new Date(
            localItem.lastModified || 0,
          ).getTime();
          return cloudTimestamp > localTimestamp;
        },
      );

      if (itemsToDownload.length > 0) {
        this.logger.log(
          "info",
          `Processing ${itemsToDownload.length} items from cloud`,
        );
      }
      const downloadPromises = itemsToDownload.map(
        async ([key, cloudItem]) => {
          if (cloudItem.deleted) {
            this.logger.log(
              "info",
              `🗑️ Processing cloud tombstone for key "${key}" (v${
                cloudItem.tombstoneVersion || 1
              })`,
            );
            await this.dataService.performDelete(key, cloudItem.type);
            const tombstoneData = {
              deleted: cloudItem.deleted,
              deletedAt: cloudItem.deletedAt || cloudItem.deleted,
              type: cloudItem.type,
              tombstoneVersion: cloudItem.tombstoneVersion || 1,
            };
            this.dataService.saveTombstoneToStorage(key, tombstoneData);
          } else {
            const path =
              cloudItem.type === "blob"
                ? `attachments/${key}.bin`
                : `items/${key}.json`;

            const data = await this.storageService.download(path);

            if (data) {
              if (cloudItem.type === "blob") {
                data.blobType = cloudItem.blobType || "";
                await this.dataService.saveItem(data, "blob", key);
              } else {
                await this.dataService.saveItem(data, cloudItem.type, key);
              }
              this.logger.log("info", `Synced key "${key}" from cloud`);
            }
          }
        },
      );
      await Promise.allSettled(downloadPromises);
      this.metadata = cloudMetadata;
      this.metadata.lastSync = cloudLastSync;
      this.setLastCloudSync(cloudLastSync);
      localStorage.setItem("tcs_metadata_etag", cloudMetadataETag);
      this.saveMetadata();
      await this.updateSyncDiagnosticsCache();
      this.logger.log("success", "Sync from cloud completed");
      return metadataWasPurged;
    } catch (error) {
      this.logger.log("error", "Failed to sync from cloud", error.message);
      throw error;
    } finally {
      this.syncInProgress = false;
    }
  }

  async createInitialSync() {
    this.logger.log("start", "Creating initial sync");
    try {
      await this.storageService.ensurePathExists("items");

      const allItemsIterator = await this.dataService.getAllItemsEfficient();
      const { itemCount } = await this.dataService.estimateDataSize();

      if (itemCount === 0) {
        this.logger.log(
          "info",
          "Initial sync found no local items to upload.",
        );
        return;
      }

      this.logger.log(
        "info",
        `[Initial Sync] Attempting to upload ${itemCount} items.`,
      );

      const cloudMetadata = { lastSync: 0, items: {} };
      let uploadedCount = 0;
      const now = Date.now();

      for await (const batch of allItemsIterator) {
        const uploadPromises = batch.map(async (item) => {
          if (item.deleted || item.reason === "tombstone") {
            const tombstoneData = {
              deleted: item.deleted || now,
              deletedAt: item.deleted || now,
              type: item.type,
              tombstoneVersion: item.tombstoneVersion || 1,
              synced: now,
            };
            return {
              id: item.id,
              metadata: tombstoneData,
              isTombstone: true,
            };
          } else {
            await this.storageService.upload(
              `items/${item.id}.json`,
              item.data,
              false,
              item.id,
            );
            const newMetadataEntry = {
              synced: now,
              type: item.type,
            };

            if (
              item.id.startsWith("CHAT_") &&
              item.type === "idb" &&
              item.data?.updatedAt
            ) {
              newMetadataEntry.lastModified = item.data.updatedAt;
            } else {
              newMetadataEntry.size = this.getItemSize(item.data);
              newMetadataEntry.lastModified = now;
            }
            return { id: item.id, metadata: newMetadataEntry };
          }
        });

        const results = await Promise.allSettled(uploadPromises);

        results.forEach((result) => {
          if (result.status === "fulfilled" && result.value) {
            const { id, metadata, isTombstone } = result.value;
            this.metadata.items[id] = metadata;
            cloudMetadata.items[id] = { ...metadata };
            if (!isTombstone) {
              uploadedCount++;
            }
          }
        });
        this.logger.log(
          `[Initial Sync] Processed batch. Total uploaded: ${uploadedCount}/${itemCount}`,
        );
      }

      if (Object.keys(cloudMetadata.items).length > 0) {
        cloudMetadata.lastSync = Date.now();
        await this.storageService.upload(
          "metadata.json",
          cloudMetadata,
          true,
        );
        this.metadata.lastSync = cloudMetadata.lastSync;
        this.setLastCloudSync(cloudMetadata.lastSync);
        this.saveMetadata();
        await this.updateSyncDiagnosticsCache();
      }

      this.logger.log(
        "success",
        `Initial sync completed - ${uploadedCount} of ${itemCount} items processed.`,
      );
    } catch (error) {
      this.logger.log("error", "Failed to create initial sync", error);
      throw error;
    }
  }
  async performFullSync() {
    if (!this.storageService || !this.storageService.isConfigured()) {
      this.logger.log(
        "skip",
        "Storage provider not configured, skipping full sync.",
      );
      return;
    }

    await this.initializeLocalMetadata();
    const urlParams = new URLSearchParams(window.location.search);
    const debugEnabled =
      urlParams.get("log") === "true" || urlParams.has("log");
    if (debugEnabled) {
      const localItems = Object.keys(this.metadata.items || {});
      const localDeleted = localItems.filter(
        (id) => this.metadata.items[id].deleted,
      ).length;
      const localActive = localItems.length - localDeleted;
      console.log(
        `📊 Local Metadata Stats: Total=${localItems.length}, Active=${localActive}, Deleted=${localDeleted}`,
      );
    }
    const metadataWasPurged = await this.syncFromCloud();

    if (metadataWasPurged) {
      this.logger.log(
        "info",
        "Metadata was purged. Forcing an upload to make the fix permanent in the cloud.",
      );
      await this.storageService.upload("metadata.json", this.metadata, true);
      localStorage.setItem("tcs_metadata_etag", "");
    }

    const cloudMetadata = await this.getCloudMetadata();
    const localMetadataEmpty =
      Object.keys(this.metadata.items || {}).length === 0;
    const cloudMetadataEmpty =
      Object.keys(cloudMetadata.items || {}).length === 0;
    if (cloudMetadataEmpty) {
      const { itemCount } = await this.dataService.estimateDataSize();
      if (itemCount > 0) {
        this.logger.log(
          "info",
          `🚀 Fresh cloud setup detected: ${itemCount} local items found with empty cloud metadata. Triggering initial sync.`,
        );
        await this.createInitialSync();
      } else {
        this.logger.log(
          "info",
          "Fresh setup with no local data - nothing to sync",
        );
      }
    } else {
      await this.syncToCloud();
    }
    const now = Date.now();
    const lastCleanup = localStorage.getItem("tcs_last-tombstone-cleanup");
    const cleanupInterval = 24 * 60 * 60 * 1000;
    if (!lastCleanup || now - parseInt(lastCleanup) > cleanupInterval) {
      this.logger.log("info", "🧹 Starting periodic tombstone cleanup");
      const localCleaned = await this.cleanupOldTombstones();
      const cloudCleaned = await this.cleanupCloudTombstones();
      localStorage.setItem("tcs_last-tombstone-cleanup", now.toString());
      if (localCleaned > 0 || cloudCleaned > 0) {
        this.logger.log(
          "success",
          `Tombstone cleanup completed: ${localCleaned} local, ${cloudCleaned} cloud`,
        );
      }
    }
    await this.updateSyncDiagnosticsCache();
  }
  async initializeLocalMetadata() {
    const isEmptyMetadata =
      Object.keys(this.metadata.items || {}).length === 0;
    if (!isEmptyMetadata) {
      return;
    }
    this.logger.log(
      "start",
      "🔧 Initializing local metadata from database contents",
    );
    const { totalSize } = await this.dataService.estimateDataSize();
    const useStreaming = totalSize > this.dataService.memoryThreshold;
    const tombstones = this.dataService.getAllTombstones();
    let itemCount = 0;
    let tombstoneCount = 0;
    this.logger.log(
      "info",
      `Using memory-efficient metadata initialization (dataset: ${this.dataService.formatSize(
        totalSize,
      )})`,
    );

    for await (const batch of this.dataService.streamAllItemsInternal()) {
      for (const item of batch) {
        if (item.id && item.data) {
          const key = item.id;
          this.metadata.items[key] = {
            synced: 0,
            type: item.type,
            size: this.getItemSize(item.data),
            lastModified: 0,
          };
          itemCount++;
        }
      }
      if (itemCount % 1000 === 0) {
        this.logger.log(
          "info",
          `Processed ${itemCount} items for metadata initialization`,
        );
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
    }
    for (const [itemId, tombstone] of tombstones.entries()) {
      if (!this.metadata.items[itemId]) {
        this.metadata.items[itemId] = {
          deleted: tombstone.deleted,
          deletedAt: tombstone.deletedAt || tombstone.deleted,
          type: tombstone.type,
          tombstoneVersion: tombstone.tombstoneVersion || 1,
          synced: 0,
        };
        tombstoneCount++;
      }
    }
    if (itemCount > 0 || tombstoneCount > 0) {
      this.saveMetadata();
      await this.updateSyncDiagnosticsCache();
      this.logger.log(
        "success",
        `✅ Local metadata initialized: ${itemCount} items, ${tombstoneCount} tombstones`,
      );
    } else {
      this.logger.log("info", "No local items found to initialize metadata");
    }
    if (this.storageService && this.storageService.isConfigured()) {
      try {
        this.logger.log(
          "info",
          "🔍 Checking cloud for missing items to restore",
        );
        const cloudMetadata = await this.getCloudMetadata();
        let restoredCount = 0;
        for (const [cloudItemId, cloudItem] of Object.entries(
          cloudMetadata.items || {},
        )) {
          if (!cloudItem.deleted && !this.metadata.items[cloudItemId]) {
            try {
              const data = await this.storageService.download(
                `items/${cloudItemId}.json`,
              );
              if (data) {
                await this.dataService.saveItem(
                  data,
                  cloudItem.type,
                  cloudItemId,
                );
                const syncTime = Date.now();
                this.metadata.items[cloudItemId] = {
                  synced: syncTime,
                  type: cloudItem.type,
                  size: cloudItem.size || this.getItemSize(data),
                  lastModified: syncTime,
                };
                restoredCount++;
                this.logger.log(
                  "info",
                  `📥 Restored missing item: ${cloudItemId}`,
                );
              }
            } catch (error) {
              this.logger.log(
                "warning",
                `Failed to restore item ${cloudItemId}: ${error.message}`,
              );
            }
          } else if (cloudItem.deleted && !this.metadata.items[cloudItemId]) {
            try {
              await this.dataService.performDelete(
                cloudItemId,
                cloudItem.type,
              );
              const tombstoneData = {
                deleted: cloudItem.deleted,
                deletedAt: cloudItem.deletedAt || cloudItem.deleted,
                type: cloudItem.type,
                tombstoneVersion: cloudItem.tombstoneVersion || 1,
                synced: Date.now(),
              };
              this.dataService.saveTombstoneToStorage(
                cloudItemId,
                tombstoneData,
              );
              this.metadata.items[cloudItemId] = tombstoneData;
              restoredCount++;
              this.logger.log(
                "info",
                `🗑️ Applied missing tombstone: ${cloudItemId}`,
              );
            } catch (error) {
              this.logger.log(
                "warning",
                `Failed to apply tombstone ${cloudItemId}: ${error.message}`,
              );
            }
          }
        }
        if (restoredCount > 0) {
          this.saveMetadata();
          await this.updateSyncDiagnosticsCache();
          this.logger.log(
            "success",
            `🔄 Restored ${restoredCount} missing items and tombstones from cloud`,
          );
        } else {
          this.logger.log(
            "info",
            "No missing items found in cloud to restore",
          );
        }
      } catch (error) {
        this.logger.log(
          "warning",
          "Could not check cloud for missing items",
          error.message,
        );
      }
    }
  }
  async cleanupCloudTombstones() {
    try {
      const cloudMetadata = await this.getCloudMetadata();
      const now = Date.now();
      const tombstoneRetentionPeriod = 30 * 24 * 60 * 60 * 1000;
      let cleanupCount = 0;
      if (cloudMetadata?.items) {
        for (const [itemId, metadata] of Object.entries(
          cloudMetadata.items,
        )) {
          if (
            metadata.deleted &&
            now - metadata.deleted > tombstoneRetentionPeriod
          ) {
            delete cloudMetadata.items[itemId];
            cleanupCount++;
          }
        }
        if (cleanupCount > 0) {
          await this.storageService.upload(
            "metadata.json",
            cloudMetadata,
            true,
          );
          this.logger.log(
            "info",
            `🧹 Cleaned up ${cleanupCount} old cloud tombstones`,
          );
        }
      }
      return cleanupCount;
    } catch (error) {
      this.logger.log(
        "error",
        "Error cleaning up cloud tombstones",
        error.message,
      );
      return 0;
    }
  }

  async cleanupOldTombstones() {
    const now = Date.now();
    const tombstoneRetentionPeriod = 30 * 24 * 60 * 60 * 1000;
    let cleanupCount = 0;
    for (let i = localStorage.length - 1; i >= 0; i--) {
      const key = localStorage.key(i);
      if (key?.startsWith("tcs_tombstone_")) {
        try {
          const tombstone = JSON.parse(localStorage.getItem(key));
          if (
            tombstone?.deleted &&
            now - tombstone.deleted > tombstoneRetentionPeriod
          ) {
            localStorage.removeItem(key);
            cleanupCount++;
          }
        } catch {
          localStorage.removeItem(key);
          cleanupCount++;
        }
      }
    }
    for (const [itemId, metadata] of Object.entries(this.metadata.items)) {
      if (
        metadata?.deleted &&
        now - metadata.deleted > tombstoneRetentionPeriod
      ) {
        delete this.metadata.items[itemId];
        cleanupCount++;
      }
    }
    if (cleanupCount > 0) {
      this.saveMetadata();
      await this.updateSyncDiagnosticsCache();
      this.logger.log("info", `🧹 Cleaned up ${cleanupCount} old tombstones`);
    }
    return cleanupCount;
  }
  async getCloudMetadataWithETag() {
    if (!this.storageService) {
      return { metadata: { lastSync: 0, items: {} }, etag: null };
    }
    try {
      const result =
        await this.storageService.downloadWithResponse("metadata.json");
      const metadata = JSON.parse(result.Body.toString());
      const etag = result.ETag;
      if (!metadata || typeof metadata !== "object") {
        return { metadata: { lastSync: 0, items: {} }, etag };
      }
      if (!metadata.items) {
        metadata.items = {};
      }
      return { metadata, etag };
    } catch (error) {
      if (error.code === "NoSuchKey" || error.statusCode === 404) {
        return { metadata: { lastSync: 0, items: {} }, etag: null };
      }
      if (
        error.result &&
        error.result.error &&
        error.result.error.code === 404
      ) {
        return { metadata: { lastSync: 0, items: {} }, etag: null };
      }
      throw error;
    }
  }
  async getCloudMetadata() {
    const { metadata } = await this.getCloudMetadataWithETag();
    return metadata;
  }
  async getSyncDiagnostics() {
    try {
      const { totalSize, itemCount, excludedItemCount } =
        await this.dataService.estimateDataSize();
      const localCount = itemCount;
      let chatItems = 0;
      for await (const batch of this.dataService.streamAllItemsInternal()) {
        for (const item of batch) {
          if (item.id.startsWith("CHAT_")) {
            chatItems++;
          }
        }
      }

      const metadataCount = Object.keys(this.metadata.items || {}).length;
      const metadataDeleted = Object.values(this.metadata.items || {}).filter(
        (item) => item.deleted,
      ).length;
      const metadataActive = metadataCount - metadataDeleted;

      const cloudMetadata = await this.getCloudMetadata();
      const cloudCount = Object.keys(cloudMetadata.items || {}).length;
      const cloudDeleted = Object.values(cloudMetadata.items || {}).filter(
        (item) => item.deleted,
      ).length;
      const cloudActive = cloudCount - cloudDeleted;
      const cloudChatItems = Object.keys(cloudMetadata.items || {}).filter(
        (id) => id.startsWith("CHAT_") && !cloudMetadata.items[id].deleted,
      ).length;

      const hasIssues =
        localCount !== metadataActive ||
        metadataActive !== cloudActive ||
        chatItems !== cloudChatItems;

      const overallStatus = hasIssues ? "⚠️" : "✅";
      const lastUpdated = new Date().toLocaleTimeString();
      const summary = `Updated: ${lastUpdated}`;

      const details = [
        { type: "📱 Local Items", count: localCount },
        { type: "📋 Local Metadata", count: metadataActive },
        { type: "☁️ Cloud Metadata", count: cloudActive },
        { type: "💬 Chat Sync", count: `${chatItems} ⟷ ${cloudChatItems}` },
        { type: "⏭️ Skipped Items", count: excludedItemCount },
      ];

      const diagnosticsData = {
        timestamp: Date.now(),
        localItems: localCount,
        localMetadata: metadataActive,
        cloudMetadata: cloudActive,
        chatSyncLocal: chatItems,
        chatSyncCloud: cloudChatItems,
        excludedItemCount: excludedItemCount,
      };
      localStorage.setItem(
        "tcs_sync_diagnostics",
        JSON.stringify(diagnosticsData),
      );

      return { overallStatus, summary, details };
    } catch (error) {
      this.logger.log(
        "error",
        "Failed to get sync diagnostics",
        error.message,
      );
      return {
        overallStatus: "❌",
        summary: "Error fetching diagnostics",
        details: [],
      };
    }
  }
  async updateSyncDiagnosticsCache() {
    try {
      const { totalSize, itemCount, excludedItemCount } =
        await this.dataService.estimateDataSize();
      const localCount = itemCount;
      let chatItems = 0;
      for await (const batch of this.dataService.streamAllItemsInternal()) {
        for (const item of batch) {
          if (item.id.startsWith("CHAT_")) {
            chatItems++;
          }
        }
      }
      const metadataCount = Object.keys(this.metadata.items || {}).length;
      const metadataDeleted = Object.values(this.metadata.items || {}).filter(
        (item) => item.deleted,
      ).length;
      const metadataActive = metadataCount - metadataDeleted;
      const cloudMetadata = await this.getCloudMetadata();
      const cloudCount = Object.keys(cloudMetadata.items || {}).length;
      const cloudDeleted = Object.values(cloudMetadata.items || {}).filter(
        (item) => item.deleted,
      ).length;
      const cloudActive = cloudCount - cloudDeleted;
      const cloudChatItems = Object.keys(cloudMetadata.items || {}).filter(
        (id) => id.startsWith("CHAT_") && !cloudMetadata.items[id].deleted,
      ).length;
      const diagnosticsData = {
        timestamp: Date.now(),
        localItems: localCount,
        localMetadata: metadataActive,
        cloudMetadata: cloudActive,
        chatSyncLocal: chatItems,
        chatSyncCloud: cloudChatItems,
        excludedItemCount: excludedItemCount,
      };
      localStorage.setItem(
        "tcs_sync_diagnostics",
        JSON.stringify(diagnosticsData),
      );
      this.logger.log("info", "📊 Sync diagnostics cache updated", {
        localItems: diagnosticsData.localItems,
        cloudItems: diagnosticsData.cloudMetadata,
        chatSync: `${diagnosticsData.chatSyncLocal}/${diagnosticsData.chatSyncCloud}`,
        timestamp: new Date(diagnosticsData.timestamp).toLocaleTimeString(),
      });
    } catch (error) {
      this.logger.log(
        "warning",
        "Failed to update sync diagnostics cache",
        error.message,
      );
    }
  }
  async forceExportToCloud() {
    this.logger.log(
      "warning",
      "⚠️ User initiated Force Export. Cloud will be overwritten.",
    );
    this.syncInProgress = true;
    try {
      const localKeys = await this.dataService.getAllItemKeys();
      const cloudObjects = await this.storageService.list("items/");
      const cloudKeys = new Set(
        cloudObjects.map((obj) =>
          obj.Key.replace(/^items\/(.*)\.json$/, "$1"),
        ),
      );
      this.logger.log(
        "info",
        `[Force Export] Found ${localKeys.size} local items and ${cloudKeys.size} cloud items.`,
      );

      this.logger.log("start", "[Force Export] Uploading all local items...");
      let uploadedCount = 0;
      for await (const batch of this.dataService.streamAllItemsInternal()) {
        const uploadPromises = batch.map((item) =>
          this.storageService.upload(`items/${item.id}.json`, item.data),
        );
        await Promise.allSettled(uploadPromises);
        uploadedCount += batch.length;
        this.logger.log(
          "info",
          `[Force Export] Uploaded batch. Total: ${uploadedCount}/${localKeys.size}`,
        );
      }
      this.logger.log("success", "[Force Export] All local items uploaded.");

      const keysToDelete = [...cloudKeys].filter(
        (key) => !localKeys.has(key),
      );
      if (keysToDelete.length > 0) {
        this.logger.log(
          "start",
          `[Force Export] Deleting ${keysToDelete.length} extraneous cloud items...`,
        );
        const deletePromises = keysToDelete.map((key) =>
          this.storageService.delete(`items/${key}.json`),
        );
        await Promise.allSettled(deletePromises);
        this.logger.log("success", "[Force Export] Cloud cleanup complete.");
      }

      this.logger.log(
        "start",
        "[Force Export] Rebuilding and uploading new metadata...",
      );
      const newMetadata = { lastSync: Date.now(), items: {} };
      const now = Date.now();
      for await (const batch of this.dataService.streamAllItemsInternal()) {
        for (const item of batch) {
          const metadataEntry = {
            synced: now,
            type: item.type,
          };
          if (
            item.id.startsWith("CHAT_") &&
            item.type === "idb" &&
            item.data?.updatedAt
          ) {
            metadataEntry.lastModified = item.data.updatedAt;
          } else {
            metadataEntry.size = this.getItemSize(item.data);
            metadataEntry.lastModified = now;
          }
          newMetadata.items[item.id] = metadataEntry;
        }
      }
      await this.storageService.upload("metadata.json", newMetadata, true);

      this.metadata = newMetadata;
      this.saveMetadata();
      localStorage.removeItem("tcs_metadata_etag");
      this.setLastCloudSync(newMetadata.lastSync);
      this.logger.log(
        "success",
        "✅ [Force Export] Operation completed successfully.",
      );
    } catch (error) {
      this.logger.log(
        "error",
        "❌ [Force Export] An error occurred during the operation.",
        error,
      );
      throw error;
    } finally {
      this.syncInProgress = false;
      await this.updateSyncDiagnosticsCache();
    }
  }

  async forceImportFromCloud() {
    this.logger.log(
      "warning",
      "⚠️ User initiated Force Import. Local data will be overwritten.",
    );
    this.syncInProgress = true;
    try {
      const cloudMetadata = await this.getCloudMetadata();
      if (Object.keys(cloudMetadata.items).length === 0) {
        this.logger.log(
          "warning",
          "[Force Import] Cloud metadata is empty. Aborting to prevent data loss.",
        );
        throw new Error("Cloud contains no data; import aborted.");
      }
      const cloudKeys = new Set(Object.keys(cloudMetadata.items));
      const localKeys = await this.dataService.getAllItemKeys();
      this.logger.log(
        "info",
        `[Force Import] Found ${cloudKeys.size} items in cloud and ${localKeys.size} items locally.`,
      );

      const keysToDelete = [...localKeys].filter(
        (key) => !cloudKeys.has(key),
      );
      if (keysToDelete.length > 0) {
        this.logger.log(
          "start",
          `[Force Import] Deleting ${keysToDelete.length} extraneous local items...`,
        );
        const deletePromises = [];
        for (const key of keysToDelete) {
          const item = (await this.dataService.getItem(key, "idb"))
            ? { type: "idb" }
            : { type: "ls" };
          deletePromises.push(this.dataService.performDelete(key, item.type));
        }
        await Promise.allSettled(deletePromises);
        this.logger.log("success", "[Force Import] Local cleanup complete.");
      }

      this.logger.log(
        "start",
        `[Force Import] Applying ${cloudKeys.size} cloud items locally...`,
      );
      const allCloudItems = Object.entries(cloudMetadata.items);
      const concurrency = 20;
      for (let i = 0; i < allCloudItems.length; i += concurrency) {
        const batch = allCloudItems.slice(i, i + concurrency);
        const downloadPromises = batch.map(async ([key, cloudItem]) => {
          if (cloudItem.deleted) {
            await this.dataService.performDelete(key, cloudItem.type);
          } else {
            const data = await this.storageService.download(
              `items/${key}.json`,
            );
            await this.dataService.saveItem(data, cloudItem.type, key);
          }
        });
        await Promise.allSettled(downloadPromises);
        this.logger.log(
          "info",
          `[Force Import] Processed batch. Total: ${i + batch.length}/${
            allCloudItems.length
          }`,
        );
      }
      this.logger.log(
        "success",
        "[Force Import] All cloud items applied locally.",
      );

      this.metadata = cloudMetadata;
      this.saveMetadata();
      localStorage.removeItem("tcs_metadata_etag");
      this.setLastCloudSync(cloudMetadata.lastSync);
      this.logger.log(
        "success",
        "✅ [Force Import] Operation completed successfully. Page will reload.",
      );
    } catch (error) {
      this.logger.log(
        "error",
        "❌ [Force Import] An error occurred during the operation.",
        error,
      );
      throw error;
    } finally {
      this.syncInProgress = false;
      await this.updateSyncDiagnosticsCache();
    }
  }
  cleanup() {
    if (this.autoSyncInterval) {
      clearInterval(this.autoSyncInterval);
      this.autoSyncInterval = null;
    }
    this.syncInProgress = false;
    this.config = null;
    this.dataService = null;
    this.storageService = null;
    this.logger = null;
    this.operationQueue = null;
    this.metadata = null;
  }
}

export class BackupService {
  constructor(dataService, storageService, logger) {
    this.dataService = dataService;
    this.storageService = storageService;
    this.logger = logger;
    this.BACKUP_INDEX_KEY = "backups/manifest-index.json";
  }

  async createSnapshot(name) {
    this.logger.log("start", `Creating server-side snapshot: ${name}`);
    try {
      await this.ensureSyncIsCurrent();
      return await this.createServerSideSnapshot(name);
    } catch (error) {
      this.logger.log(
        "error",
        "Server-side snapshot creation failed",
        error.message,
      );
      throw error;
    }
  }

  async checkAndPerformDailyBackup() {
    if (!this.storageService || !this.storageService.isConfigured()) {
      this.logger.log(
        "skip",
        "Storage provider not configured, skipping daily backup.",
      );
      return false;
    }
    const lastBackupStr = localStorage.getItem("tcs_last-daily-backup");
    const now = new Date();
    const currentDateStr = `${now.getFullYear()}${String(
      now.getMonth() + 1,
    ).padStart(2, "0")}${String(now.getDate()).padStart(2, "0")}`;
    if (!lastBackupStr || lastBackupStr !== currentDateStr) {
      this.logger.log("info", "Starting daily backup...");
      await this.performDailyBackup();
      localStorage.setItem("tcs_last-daily-backup", currentDateStr);
      this.logger.log("success", "Daily backup completed");
      return true;
    }
    return false;
  }

  async performDailyBackup() {
    this.logger.log("info", "Starting server-side daily backup");
    try {
      await this.ensureSyncIsCurrent();
      return await this.createServerSideDailyBackup();
    } catch (error) {
      this.logger.log(
        "error",
        "Server-side daily backup failed",
        error.message,
      );
      throw error;
    }
  }

  async ensureSyncIsCurrent() {
    this.logger.log("info", "Ensuring sync is current before backup");
    const orchestrator = window.cloudSyncApp?.syncOrchestrator;
    if (orchestrator && !orchestrator.syncInProgress) {
      try {
        await orchestrator.performFullSync();
        this.logger.log("success", "Sync completed before backup");
      } catch (error) {
        this.logger.log(
          "warning",
          `Pre-backup sync failed: ${error.message}, proceeding with backup anyway`,
        );
      }
    } else {
      this.logger.log(
        "info",
        "Sync already in progress or not available, proceeding with backup",
      );
    }
  }

  async createServerSideSnapshot(name) {
    this.logger.log(
      "info",
      "Creating server-side snapshot using provider's copy operations",
    );
    const timestamp = new Date()
      .toISOString()
      .replace(/[-:]/g, "")
      .replace(/\..+/, "");
    const backupFolder = `backups/s-${name.replace(
      /[^a-zA-Z0-9]/g,
      "-",
    )}-${timestamp}`;

    try {
      await this.storageService.deleteFolder(backupFolder);
    } catch (_) {}

    try {
      const itemsDestinationPath = `${backupFolder}/items`;
      this.logger.log(
        "info",
        `Pre-creating backup path: "${itemsDestinationPath}"`,
      );
      await this.storageService.ensurePathExists(itemsDestinationPath);
      this.logger.log("success", "Backup path created successfully.");

      const itemsList = await this.storageService.list("items/");
      this.logger.log(
        "info",
        `Found ${itemsList.length} items to backup via server-side copy`,
      );

      let copiedItems = 0;
      const itemsToProcess = itemsList.filter(
        (item) => item.Key && item.Key.startsWith("items/"),
      );

      const concurrency = 20;
      for (let i = 0; i < itemsToProcess.length; i += concurrency) {
        const batch = itemsToProcess.slice(i, i + concurrency);
        const copyPromises = batch.map(async (item) => {
          try {
            const destinationKey = `${backupFolder}/${item.Key}`;
            await this.storageService.copyObject(item.Key, destinationKey);
            return { success: true, key: item.Key };
          } catch (copyError) {
            const errorMessage =
              copyError.result?.error?.message ||
              copyError.message ||
              JSON.stringify(copyError);
            this.logger.log(
              "warning",
              `Failed to copy item ${item.Key}: ${errorMessage}`,
            );
            return { success: false, key: item.Key, error: errorMessage };
          }
        });

        const batchResults = await Promise.allSettled(copyPromises);
        const successfulCopies = batchResults.filter(
          (result) => result.status === "fulfilled" && result.value?.success,
        ).length;
        copiedItems += successfulCopies;

        if (
          copiedItems % 200 === 0 ||
          i + concurrency >= itemsToProcess.length
        ) {
          this.logger.log(
            "info",
            `Server-side copied ${copiedItems}/${itemsToProcess.length} items`,
          );
        }
      }

      try {
        const metadataDestination = `${backupFolder}/metadata.json`;
        await this.storageService.copyObject(
          "metadata.json",
          metadataDestination,
        );
        this.logger.log(
          "info",
          "Server-side copied metadata.json to snapshot",
        );
      } catch (metadataError) {
        this.logger.log(
          "warning",
          `Failed to copy metadata: ${metadataError.message}`,
        );
      }

      const manifest = {
        type: "server-side-snapshot",
        name: name,
        created: Date.now(),
        totalItems: itemsToProcess.length,
        copiedItems: copiedItems,
        format: "server-side",
        version: "3.0",
        backupFolder: backupFolder,
      };

      await this.storageService.upload(
        `${backupFolder}/backup-manifest.json`,
        manifest,
        true,
      );
      await this._addOrUpdateBackupInIndex(manifest);

      this.logger.log(
        "success",
        `Server-side snapshot created: ${backupFolder} (${copiedItems} items copied)`,
      );
      return true;
    } catch (error) {
      const errorMessage =
        error.result?.error?.message ||
        error.message ||
        JSON.stringify(error);
      this.logger.log(
        "error",
        `Server-side snapshot failed: ${errorMessage}`,
      );
      throw error;
    }
  }

  async createServerSideDailyBackup() {
    this.logger.log(
      "info",
      "Creating server-side daily backup using provider's copy operations",
    );
    const today = new Date();
    const dateString = `${today.getFullYear()}${String(
      today.getMonth() + 1,
    ).padStart(2, "0")}${String(today.getDate()).padStart(2, "0")}`;
    const backupFolder = `backups/typingmind-backup-${dateString}`;

    try {
      await this.storageService.deleteFolder(backupFolder);
    } catch (_) {}

    try {
      const itemsDestinationPath = `${backupFolder}/items`;
      this.logger.log(
        "info",
        `Pre-creating backup path: "${itemsDestinationPath}"`,
      );
      await this.storageService.ensurePathExists(itemsDestinationPath);
      this.logger.log("success", "Backup path created successfully.");

      const itemsList = await this.storageService.list("items/");
      this.logger.log(
        "info",
        `Found ${itemsList.length} items for server-side daily backup`,
      );

      let copiedItems = 0;
      const itemsToProcess = itemsList.filter(
        (item) => item.Key && item.Key.startsWith("items/"),
      );

      const concurrency = 20;
      for (let i = 0; i < itemsToProcess.length; i += concurrency) {
        const batch = itemsToProcess.slice(i, i + concurrency);
        const copyPromises = batch.map(async (item) => {
          try {
            const destinationKey = `${backupFolder}/${item.Key}`;
            await this.storageService.copyObject(item.Key, destinationKey);
            return { success: true, key: item.Key };
          } catch (copyError) {
            const errorMessage =
              copyError.result?.error?.message ||
              copyError.message ||
              JSON.stringify(copyError);
            this.logger.log(
              "warning",
              `Failed to copy item ${item.Key}: ${errorMessage}`,
            );
            return { success: false, key: item.Key, error: errorMessage };
          }
        });

        const batchResults = await Promise.allSettled(copyPromises);
        const successfulCopies = batchResults.filter(
          (result) => result.status === "fulfilled" && result.value?.success,
        ).length;
        copiedItems += successfulCopies;

        if (
          copiedItems % 200 === 0 ||
          i + concurrency >= itemsToProcess.length
        ) {
          this.logger.log(
            "info",
            `Daily backup: server-side copied ${copiedItems}/${itemsToProcess.length} items`,
          );
        }
      }

      try {
        const metadataDestination = `${backupFolder}/metadata.json`;
        await this.storageService.copyObject(
          "metadata.json",
          metadataDestination,
        );
        this.logger.log(
          "info",
          "Server-side copied metadata.json to daily backup",
        );
      } catch (metadataError) {
        this.logger.log(
          "warning",
          `Failed to copy metadata to daily backup: ${metadataError.message}`,
        );
      }

      const manifest = {
        type: "server-side-daily-backup",
        name: "daily-auto",
        created: Date.now(),
        totalItems: itemsToProcess.length,
        copiedItems: copiedItems,
        format: "server-side",
        version: "3.0",
        backupFolder: backupFolder,
      };

      await this.storageService.upload(
        `${backupFolder}/backup-manifest.json`,
        manifest,
        true,
      );
      await this._addOrUpdateBackupInIndex(manifest);

      this.logger.log(
        "success",
        `Server-side daily backup created: ${backupFolder} (${copiedItems} items copied)`,
      );
      await this.cleanupOldBackups();
      return true;
    } catch (error) {
      const errorMessage =
        error.result?.error?.message ||
        error.message ||
        JSON.stringify(error);
      this.logger.log(
        "error",
        `Server-side daily backup failed: ${errorMessage}`,
      );
      throw error;
    }
  }

  formatFileSize(bytes) {
    if (bytes === 0) return "0 B";
    const k = 1024;
    const sizes = ["B", "KB", "MB", "GB"];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + " " + sizes[i];
  }

  async _getBackupIndex() {
    try {
      const index = await this.storageService.download(
        this.BACKUP_INDEX_KEY,
        true,
      );
      return Array.isArray(index) ? index : [];
    } catch (error) {
      if (error.code === "NoSuchKey" || error.statusCode === 404) {
        this.logger.log("info", "Backup index not found, will create it.");
        return null;
      }
      // Handle corrupted JSON gracefully
      if (error.message && error.message.includes("Invalid JSON")) {
        this.logger.log(
          "warn",
          "Backup index is corrupted, will rebuild it.",
        );
        // Try to delete the corrupted index
        try {
          await this.storageService.delete(this.BACKUP_INDEX_KEY);
          this.logger.log("info", "Corrupted backup index deleted.");
        } catch (deleteError) {
          this.logger.log(
            "warn",
            "Could not delete corrupted index",
            deleteError,
          );
        }
        return null;
      }
      throw error;
    }
  }

  async _addOrUpdateBackupInIndex(newManifest) {
    try {
      let index = (await this._getBackupIndex()) || [];
      const filteredIndex = index.filter(
        (m) => m.backupFolder !== newManifest.backupFolder,
      );
      filteredIndex.push(newManifest);
      await this.storageService.upload(
        this.BACKUP_INDEX_KEY,
        filteredIndex,
        true,
      );
      this.logger.log("info", "Backup index updated with new backup.");
    } catch (error) {
      this.logger.log(
        "warning",
        "Could not update backup index. It may be rebuilt on next load.",
        error,
      );
    }
  }

  async _removeBackupFromIndex(manifestKey) {
    try {
      let index = await this._getBackupIndex();
      if (index === null) return;
      const backupFolderToDelete = manifestKey.replace(
        "/backup-manifest.json",
        "",
      );
      const updatedIndex = index.filter(
        (m) => m.backupFolder !== backupFolderToDelete,
      );
      if (updatedIndex.length < index.length) {
        await this.storageService.upload(
          this.BACKUP_INDEX_KEY,
          updatedIndex,
          true,
        );
        this.logger.log("info", "Backup index updated after deletion.");
      }
    } catch (error) {
      this.logger.log(
        "warning",
        "Could not update backup index after deletion.",
        error,
      );
    }
  }

  async loadBackupList() {
    try {
      let manifests = await this._getBackupIndex();

      if (manifests === null) {
        this.logger.log(
          "info",
          "Performing one-time scan to build backup index. This may take a moment.",
        );
        const objects = await this.storageService.list("backups/");
        const manifestPromises = [];

        const hasManifestKeys = objects.some(
          (obj) => obj.Key && obj.Key.endsWith("/backup-manifest.json"),
        );

        if (hasManifestKeys) {
          for (const obj of objects) {
            if (obj.Key.endsWith("/backup-manifest.json")) {
              manifestPromises.push(
                this.storageService.download(obj.Key, true).catch(() => null),
              );
            }
          }
        } else {
          for (const folder of objects) {
            const folderKey =
              folder.Key && folder.Key.endsWith("/")
                ? folder.Key.slice(0, -1)
                : folder.Key;
            const manifestKey = `${folderKey}/backup-manifest.json`;
            manifestPromises.push(
              this.storageService
                .download(manifestKey, true)
                .catch(() => null),
            );
          }
        }
        const downloadedManifests = (
          await Promise.all(manifestPromises)
        ).filter(Boolean);
        await this.storageService.upload(
          this.BACKUP_INDEX_KEY,
          downloadedManifests,
          true,
        );
        this.logger.log("success", "Backup index created from full scan.");
        manifests = downloadedManifests;
      }

      const backups = [];
      for (const manifest of manifests) {
        if (manifest && manifest.backupFolder) {
          const backupFolder = manifest.backupFolder;
          const backupName = backupFolder.replace("backups/", "");
          const backupType = this.getBackupType(backupName);
          backups.push({
            key: `${backupFolder}/backup-manifest.json`,
            name: backupName,
            displayName: backupName,
            modified: new Date(manifest.created),
            format: "server-side",
            totalItems: manifest.totalItems,
            copiedItems: manifest.copiedItems,
            type: backupType,
            backupFolder: backupFolder,
            sortOrder: backupType === "snapshot" ? 1 : 2,
          });
        }
      }

      return backups.sort((a, b) => {
        if (a.sortOrder !== b.sortOrder) {
          return a.sortOrder - b.sortOrder;
        }
        return new Date(b.modified) - new Date(a.modified);
      });
    } catch (error) {
      this.logger.log("error", "Failed to load backup list", error.message);
      return [];
    }
  }

  getBackupType(filename) {
    if (filename.startsWith("s-")) {
      return "snapshot";
    } else if (filename.startsWith("typingmind-backup-")) {
      return "daily";
    }
    return "unknown";
  }

  async restoreFromBackup(key) {
    this.logger.log("start", `Restoring from backup: ${key}`);
    try {
      if (key.endsWith("/backup-manifest.json")) {
        return await this.restoreFromServerSideBackup(key);
      } else {
        this.logger.log(
          "error",
          "Invalid or unsupported backup format selected for restore.",
        );
        throw new Error("Unsupported backup format");
      }
    } catch (error) {
      this.logger.log("error", "Backup restoration failed", error.message);
      throw error;
    }
  }

  async restoreFromServerSideBackup(manifestKey) {
    this.logger.log("info", "Restoring from server-side backup format");

    try {
      const manifest = await this.storageService.download(manifestKey, true);
      if (!manifest || manifest.format !== "server-side") {
        throw new Error("Invalid server-side backup manifest");
      }

      const backupFolder = manifest.backupFolder;
      this.logger.log(
        "info",
        `Restoring server-side backup: ${manifest.name} (${manifest.totalItems} items)`,
      );

      const backupFiles = await this.storageService.list(backupFolder + "/");
      const itemFiles = backupFiles.filter(
        (file) =>
          file.Key.startsWith(backupFolder + "/items/") &&
          file.Key.endsWith(".json"),
      );

      this.logger.log(
        "info",
        `Found ${itemFiles.length} items to restore via provider copy`,
      );
      this.logger.log(
        "warning",
        "⚠️ CRITICAL: This will overwrite ALL cloud data.",
      );

      let restoredCount = 0;
      const concurrency = 20;

      for (let i = 0; i < itemFiles.length; i += concurrency) {
        const batch = itemFiles.slice(i, i + concurrency);
        const copyPromises = batch.map(async (file) => {
          try {
            const itemFilename = file.Key.replace(backupFolder + "/", "");
            await this.storageService.copyObject(file.Key, itemFilename);
            return { success: true, key: file.Key };
          } catch (copyError) {
            this.logger.log(
              "warning",
              `Failed to restore item ${file.Key}: ${copyError.message}`,
            );
            return {
              success: false,
              key: file.Key,
              error: copyError.message,
            };
          }
        });

        const batchResults = await Promise.allSettled(copyPromises);
        const successfulRestores = batchResults.filter(
          (result) => result.status === "fulfilled" && result.value?.success,
        ).length;
        restoredCount += successfulRestores;

        if (
          restoredCount % 200 === 0 ||
          i + concurrency >= itemFiles.length
        ) {
          this.logger.log(
            "info",
            `Server-side restored ${restoredCount}/${itemFiles.length} items`,
          );
        }
      }

      const metadataFile = backupFiles.find(
        (file) => file.Key === backupFolder + "/metadata.json",
      );
      if (metadataFile) {
        try {
          await this.storageService.copyObject(
            metadataFile.Key,
            "metadata.json",
          );
          this.logger.log("info", "Server-side restored metadata.json");
        } catch (metadataError) {
          this.logger.log(
            "warning",
            `Failed to restore metadata: ${metadataError.message}`,
          );
        }
      }

      this.logger.log(
        "start",
        "🧹 Starting local data reconciliation post-restore...",
      );

      const restoredCloudMetadata = await this.storageService.download(
        "metadata.json",
        true,
      );
      const validCloudKeys = new Set(
        Object.keys(restoredCloudMetadata.items || {}),
      );
      this.logger.log(
        "info",
        `Restored state contains ${validCloudKeys.size} valid items.`,
      );

      const localItemsIterator = this.dataService.streamAllItemsInternal();
      let cleanedItemCount = 0;
      let deletionPromises = [];
      this.logger.log(
        "info",
        "Scanning local database for extraneous items...",
      );

      for await (const batch of localItemsIterator) {
        for (const localItem of batch) {
          if (!validCloudKeys.has(localItem.id)) {
            deletionPromises.push(
              this.dataService.performDelete(localItem.id, localItem.type),
            );
            cleanedItemCount++;
          }
        }
        if (deletionPromises.length > 50) {
          await Promise.all(deletionPromises);
          deletionPromises = [];
        }
      }
      if (deletionPromises.length > 0) {
        await Promise.all(deletionPromises);
      }

      if (cleanedItemCount > 0) {
        this.logger.log(
          "success",
          `✅ Successfully cleaned up ${cleanedItemCount} extraneous local items.`,
        );
      } else {
        this.logger.log(
          "info",
          "✅ No extraneous local items found. Local DB is clean.",
        );
      }

      localStorage.removeItem("tcs_local-metadata");
      localStorage.removeItem("tcs_last-cloud-sync");
      localStorage.removeItem("tcs_metadata_etag");

      this.logger.log(
        "success",
        `Server-side backup restore completed: ${restoredCount} items restored via provider copy`,
      );
      this.logger.log(
        "success",
        "Page will reload in 3 seconds to sync restored data.",
      );

      setTimeout(() => {
        window.location.reload();
      }, 3000);

      return true;
    } catch (error) {
      this.logger.log(
        "error",
        `Server-side backup restore failed: ${error.message}`,
      );
      throw error;
    }
  }

  async cleanupOldBackups() {
    try {
      const thirtyDaysAgo = Date.now() - 30 * 24 * 60 * 60 * 1000;
      let deletedBackups = 0;

      const index = await this._getBackupIndex();
      if (!index) return;

      const remainingManifests = [];
      const manifestsToDelete = [];

      for (const manifest of index) {
        const isOld = new Date(manifest.created).getTime() < thirtyDaysAgo;
        if (isOld && manifest.type === "server-side-daily-backup") {
          manifestsToDelete.push(manifest);
        } else {
          remainingManifests.push(manifest);
        }
      }

      if (manifestsToDelete.length > 0) {
        for (const manifest of manifestsToDelete) {
          try {
            const backupFolder = manifest.backupFolder;
            await this.storageService.deleteFolder(backupFolder);
            deletedBackups++;
            this.logger.log(
              "info",
              `Cleaned up old daily backup: ${backupFolder}`,
            );
          } catch (error) {
            this.logger.log(
              "warning",
              `Failed to cleanup backup folder: ${manifest.backupFolder}`,
            );
            remainingManifests.push(manifest);
          }
        }

        await this.storageService.upload(
          this.BACKUP_INDEX_KEY,
          remainingManifests,
          true,
        );
      }

      if (deletedBackups > 0) {
        this.logger.log(
          "success",
          `Cleaned up ${deletedBackups} old daily backups`,
        );
      }
    } catch (error) {
      this.logger.log(
        "error",
        "Failed to cleanup old backups",
        error.message,
      );
    }
  }
}
