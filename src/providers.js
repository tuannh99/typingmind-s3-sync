/**
 * A generic async retry utility with exponential backoff.
 * @param {Function} operation - The async function to execute.
 * @param {object} options - Configuration for the retry logic.
 * @param {number} [options.maxRetries=3] - Maximum number of retries.
 * @param {number} [options.delay=1000] - Initial delay in ms.
 * @param {Function} [options.isRetryable] - A function that takes an error and returns true if it should be retried.
 * @param {Function} [options.onRetry] - A function called before a retry attempt.
 */
export async function retryAsync(operation, options = {}) {
  const {
    maxRetries = 3,
    delay = 1000,
    isRetryable = () => true,
    onRetry = () => {},
  } = options;
  let lastError;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await operation();
    } catch (error) {
      lastError = error;
      if (attempt === maxRetries || !isRetryable(error)) {
        throw error;
      }
      const retryDelay = Math.min(
        delay * Math.pow(2, attempt) + Math.random() * 1000,
        30000,
      );
      onRetry(error, attempt + 1, retryDelay);
      await new Promise((resolve) => setTimeout(resolve, retryDelay));
    }
  }
  throw lastError;
}
export class IStorageProvider {
  constructor(configManager, cryptoService, logger) {
    if (this.constructor === IStorageProvider) {
      throw new Error("Cannot instantiate abstract class IStorageProvider.");
    }
    this.config = configManager;
    this.crypto = cryptoService;
    this.logger = logger;
  }

  static get displayName() {
    return "Unnamed Provider";
  }

  /**
   * Returns the HTML and event setup logic for this provider's config UI.
   * @returns {{html: string, setupEventListeners: function(HTMLElement, IStorageProvider, ConfigManager, Logger): void}}
   */
  static getConfigurationUI() {
    return {
      html: '<p class="text-zinc-400">This provider has no specific configuration.</p>',
      setupEventListeners: () => {},
    };
  }

  async delete(key) {
    throw new Error("Method 'delete()' must be implemented.");
  }

  async deleteFolder(folderPath) {
    throw new Error("Method 'deleteFolder()' must be implemented.");
  }

  isConfigured() {
    throw new Error("Method 'isConfigured()' must be implemented.");
  }

  async initialize() {
    throw new Error("Method 'initialize()' must be implemented.");
  }

  async handleAuthentication() {
    this.logger.log(
      "info",
      `${this.constructor.name} does not require interactive authentication.`,
    );
    return Promise.resolve();
  }

  async upload(key, data, isMetadata = false) {
    throw new Error("Method 'upload()' must be implemented.");
  }

  async download(key, isMetadata = false) {
    throw new Error("Method 'download()' must be implemented.");
  }

  async list(prefix = "") {
    throw new Error("Method 'list()' must be implemented.");
  }

  async downloadWithResponse(key) {
    throw new Error("Method 'downloadWithResponse()' must be implemented.");
  }

  async copyObject(sourceKey, destinationKey) {
    throw new Error("Method 'copyObject()' must be implemented.");
  }

  async verify() {
    this.logger.log(
      "info",
      `Verifying connection for ${this.constructor.name}...`,
    );
    await this.list("");
    this.logger.log(
      "success",
      `Connection for ${this.constructor.name} verified.`,
    );
  }

  async ensurePathExists(path) {
    throw new Error("Method 'ensurePathExists()' must be implemented.");
  }
}

export class S3Service extends IStorageProvider {
  constructor(configManager, cryptoService, logger) {
    super(configManager, cryptoService, logger);
    this.client = null;
    this.sdkLoaded = false;
  }

  static get displayName() {
    return "Amazon S3 (or S3-Compatible)";
  }

  static getConfigurationUI() {
    const html = `
      <div class="space-y-2">
        <div class="flex space-x-4">
          <div class="w-2/3">
            <label for="aws-bucket" class="block text-sm font-medium text-zinc-300">Bucket Name <span class="text-red-400">*</span></label>
            <input id="aws-bucket" name="aws-bucket" type="text" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
          </div>
          <div class="w-1/3">
            <label for="aws-region" class="block text-sm font-medium text-zinc-300">Region <span class="text-red-400">*</span></label>
            <input id="aws-region" name="aws-region" type="text" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
          </div>
        </div>
        <div>
          <label for="aws-access-key" class="block text-sm font-medium text-zinc-300">Access Key <span class="text-red-400">*</span></label>
          <input id="aws-access-key" name="aws-access-key" type="password" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
        </div>
        <div>
          <label for="aws-secret-key" class="block text-sm font-medium text-zinc-300">Secret Key <span class="text-red-400">*</span></label>
          <input id="aws-secret-key" name="aws-secret-key" type="password" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
        </div>
        <div>
          <label for="aws-endpoint" class="block text-sm font-medium text-zinc-300">S3 Compatible Storage Endpoint</label>
          <input id="aws-endpoint" name="aws-endpoint" type="text" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off">
        </div>
      </div>
    `;

    const setupEventListeners = (container, providerInstance, config) => {
      container.querySelector("#aws-bucket").value =
        config.get("bucketName") || "";
      container.querySelector("#aws-region").value =
        config.get("region") || "";
      container.querySelector("#aws-access-key").value =
        config.get("accessKey") || "";
      container.querySelector("#aws-secret-key").value =
        config.get("secretKey") || "";
      container.querySelector("#aws-endpoint").value =
        config.get("endpoint") || "";
    };

    return { html, setupEventListeners };
  }

  isConfigured() {
    return !!(
      this.config.get("accessKey") &&
      this.config.get("secretKey") &&
      this.config.get("region") &&
      this.config.get("bucketName")
    );
  }

  async initialize() {
    if (!this.isConfigured()) throw new Error("AWS configuration incomplete");
    await this.loadSDK();
    const config = this.config.config;
    const s3Config = {
      accessKeyId: config.accessKey,
      secretAccessKey: config.secretKey,
      region: config.region,
    };
    if (config.endpoint) {
      s3Config.endpoint = config.endpoint;
      s3Config.s3ForcePathStyle = true;
    }
    AWS.config.update(s3Config);
    this.client = new AWS.S3();
  }
  async loadSDK() {
    if (this.sdkLoaded || window.AWS) {
      this.sdkLoaded = true;
      return;
    }
    return new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.src = "https://sdk.amazonaws.com/js/aws-sdk-2.1692.0.min.js";
      script.onload = () => {
        this.sdkLoaded = true;
        resolve();
      };
      script.onerror = () => reject(new Error("Failed to load AWS SDK"));
      document.head.appendChild(script);
    });
  }

  /**
   * Enhanced error information extraction for AWS SDK errors
   * @param {Error} error - The AWS SDK error object
   * @returns {string} - A detailed error description
   */
  extractErrorDetails(error) {
    if (!error) return "Unknown error";
    const details = [];
    if (error.message) {
      details.push(`Message: ${error.message}`);
    }
    if (error.code) {
      details.push(`Code: ${error.code}`);
    }
    if (error.statusCode) {
      details.push(`Status: ${error.statusCode}`);
    }
    if (error.requestId) {
      details.push(`RequestId: ${error.requestId}`);
    }
    if (error.extendedRequestId) {
      details.push(`ExtRequestId: ${error.extendedRequestId}`);
    }
    if (error.region) {
      details.push(`Region: ${error.region}`);
    }
    if (error.serviceName) {
      details.push(`Service: ${error.serviceName}`);
    }
    if (error.operationName) {
      details.push(`Operation: ${error.operationName}`);
    }
    if (error.retryable !== undefined) {
      details.push(`Retryable: ${error.retryable}`);
    }
    if (error.time) {
      details.push(`Time: ${error.time}`);
    }
    if (error.headers) {
      const relevantHeaders = [
        "x-amz-request-id",
        "x-amz-id-2",
        "x-amz-bucket-region",
      ];
      relevantHeaders.forEach((header) => {
        if (error.headers[header]) {
          details.push(`${header}: ${error.headers[header]}`);
        }
      });
    }
    if (error.networkError) {
      details.push(
        `Network: ${error.networkError.message || error.networkError}`,
      );
    }
    if (error.originalError && error.originalError !== error) {
      details.push(
        `Original: ${error.originalError.message || error.originalError}`,
      );
    }
    if (details.length === 0) {
      const fallbackProps = ["name", "type", "errorType", "errorMessage"];
      for (const prop of fallbackProps) {
        if (error[prop]) {
          details.push(`${prop}: ${error[prop]}`);
          break;
        }
      }
    }
    if (details.length === 0) {
      try {
        const errorStr = JSON.stringify(error, null, 2);
        if (errorStr && errorStr !== "{}") {
          details.push(`Raw: ${errorStr}`);
        } else {
          details.push(
            `Type: ${typeof error}, Constructor: ${
              error.constructor?.name || "Unknown"
            }`,
          );
        }
      } catch (stringifyError) {
        details.push(`Unstringifiable error of type: ${typeof error}`);
      }
    }
    return details.length > 0 ? details.join(" | ") : "Unknown AWS error";
  }

  async upload(key, data, isMetadata = false, itemKey = null) {
    return retryAsync(
      async () => {
        try {
          const isAttachment = key.startsWith("attachments/");
          const body = isMetadata
            ? JSON.stringify(data)
            : key.startsWith("attachments/")
              ? await this.crypto.encryptBytes(data)
              : await this.crypto.encrypt(data, itemKey || key);

          const params = {
            Bucket: this.config.get("bucketName"),
            Key: key,
            Body: body,
            ContentType: isMetadata
              ? "application/json"
              : "application/octet-stream",
          };
          if (isMetadata) {
            params.CacheControl =
              "no-cache, no-store, max-age=0, must-revalidate";
          }
          const result = await this.client.upload(params).promise();
          this.logger.log("success", `Uploaded ${key}`, {
            ETag: result.ETag,
          });
          return result;
        } catch (error) {
          this.logger.log(
            "error",
            `Failed to upload ${key}: ${this.extractErrorDetails(error)}`,
          );
          throw error;
        }
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
        onRetry: (error, attempt) => {
          this.logger.log(
            "warning",
            `[S3 Upload] Retry ${attempt}/${3} - ${this.extractErrorDetails(
              error,
            )}`,
          );
        },
      },
    );
  }

  async uploadRaw(key, data) {
    return retryAsync(
      async () => {
        try {
          const result = await this.client
            .upload({
              Bucket: this.config.get("bucketName"),
              Key: key,
              Body: data,
              ContentType: key.endsWith(".zip")
                ? "application/zip"
                : "application/octet-stream",
            })
            .promise();
          this.logger.log("success", `Uploaded raw ${key}`, {
            ETag: result.ETag,
          });
          return result;
        } catch (error) {
          this.logger.log(
            "error",
            `Failed to upload raw ${key}: ${this.extractErrorDetails(error)}`,
          );
          throw error;
        }
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }
  async download(key, isMetadata = false) {
    return retryAsync(
      async () => {
        const isAttachment = key.startsWith("attachments/");

        const result = await this.client
          .getObject({ Bucket: this.config.get("bucketName"), Key: key })
          .promise();

        const bodyBytes = new Uint8Array(result.Body);

        if (isMetadata) {
          // Use TextDecoder to properly convert Uint8Array to string
          const jsonString = new TextDecoder().decode(bodyBytes).trim();
          // Validate JSON before parsing
          if (!jsonString || jsonString.length === 0) {
            throw new Error("Empty JSON data received");
          }
          try {
            return JSON.parse(jsonString);
          } catch (parseError) {
            // Log the problematic data for debugging
            console.error(`Failed to parse JSON for key: ${key}`);
            console.error(`First 100 chars: ${jsonString.substring(0, 100)}`);
            throw new Error(
              `Invalid JSON data in ${key}: ${parseError.message}`,
            );
          }
        } else if (isAttachment) {
          return await this.crypto.decryptBytes(bodyBytes);
        } else {
          return await this.crypto.decrypt(bodyBytes);
        }
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }
  async downloadRaw(key) {
    return retryAsync(
      async () => {
        const result = await this.client
          .getObject({ Bucket: this.config.get("bucketName"), Key: key })
          .promise();
        return new Uint8Array(result.Body);
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }
  async delete(key) {
    return retryAsync(
      async () => {
        await this.client
          .deleteObject({ Bucket: this.config.get("bucketName"), Key: key })
          .promise();
        this.logger.log("success", `Deleted ${key}`);
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }

  async deleteFolder(folderPath) {
    return retryAsync(async () => {
      const prefix = folderPath.endsWith("/") ? folderPath : folderPath + "/";
      this.logger.log(
        "info",
        `[S3] Deleting all objects with prefix: ${prefix}`,
      );

      const objectsToDelete = await this.list(prefix);
      if (objectsToDelete.length === 0) {
        this.logger.log(
          "info",
          `[S3] No objects found for prefix ${prefix} to delete.`,
        );
        return;
      }

      const keysToDelete = objectsToDelete.map((obj) => ({ Key: obj.Key }));
      const bucketName = this.config.get("bucketName");

      const chunks = [];
      for (let i = 0; i < keysToDelete.length; i += 1000) {
        chunks.push(keysToDelete.slice(i, i + 1000));
      }

      for (const chunk of chunks) {
        const params = {
          Bucket: bucketName,
          Delete: { Objects: chunk },
        };
        const result = await this.client.deleteObjects(params).promise();
        if (result.Errors && result.Errors.length > 0) {
          this.logger.log(
            "error",
            "[S3] Errors during batch deletion",
            result.Errors,
          );
          throw new Error(`S3 deletion error: ${result.Errors[0].Message}`);
        }
      }
      this.logger.log(
        "success",
        `[S3] Deleted ${keysToDelete.length} objects for folder: ${folderPath}`,
      );
    });
  }

  async list(prefix = "") {
    return retryAsync(
      async () => {
        const allContents = [];
        let continuationToken = undefined;
        this.logger.log(
          "info",
          `[S3Service] Starting paginated list for prefix: "${prefix}"`,
        );
        do {
          const params = {
            Bucket: this.config.get("bucketName"),
            Prefix: prefix,
            ContinuationToken: continuationToken,
          };
          const result = await this.client.listObjectsV2(params).promise();
          if (result.Contents) {
            allContents.push(...result.Contents);
          }
          this.logger.log(
            "info",
            `[S3Service] Fetched page with ${
              result.Contents?.length || 0
            } items. Total so far: ${allContents.length}. IsTruncated: ${
              result.IsTruncated
            }`,
          );
          if (result.IsTruncated) {
            continuationToken = result.NextContinuationToken;
          } else {
            continuationToken = undefined;
          }
        } while (continuationToken);
        this.logger.log(
          "success",
          `[S3Service] Paginated list complete. Total objects found: ${allContents.length}`,
        );
        return allContents;
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }
  async downloadWithResponse(key) {
    return retryAsync(
      async () => {
        const result = await this.client
          .getObject({ Bucket: this.config.get("bucketName"), Key: key })
          .promise();
        return result;
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }
  async copyObject(sourceKey, destinationKey) {
    return retryAsync(
      async () => {
        const result = await this.client
          .copyObject({
            Bucket: this.config.get("bucketName"),
            CopySource: `${this.config.get("bucketName")}/${sourceKey}`,
            Key: destinationKey,
          })
          .promise();
        this.logger.log("success", `Copied ${sourceKey} → ${destinationKey}`);
        return result;
      },
      {
        isRetryable: (error) =>
          !(error.code === "NoSuchKey" || error.statusCode === 404),
      },
    );
  }

  async ensurePathExists(path) {
    return Promise.resolve();
  }
}

export class GoogleDriveService extends IStorageProvider {
  constructor(configManager, cryptoService, logger) {
    super(configManager, cryptoService, logger);
    this.DRIVE_SCOPES = "https://www.googleapis.com/auth/drive.file";
    this.APP_FOLDER_NAME = "TypingMind-Cloud-Sync";
    this.gapiReady = false;
    this.gisReady = false;
    this.tokenClient = null;
    this.pathIdCache = new Map();
    this.pathCreationPromises = new Map();
    this.tokenCache = null;
  }

  static get displayName() {
    return "Google Drive";
  }

  static getConfigurationUI() {
    const html = `
      <div class="space-y-2">
        <div>
          <label for="google-client-id" class="block text-sm font-medium text-zinc-300">Google Cloud Client ID <span class="text-red-400">*</span></label>
          <input id="google-client-id" name="google-client-id" type="text" class="w-full px-2 py-1.5 border border-zinc-600 rounded-md shadow-sm focus:outline-none focus:ring-blue-500 focus:border-blue-500 sm:text-sm dark:bg-zinc-700 text-white" autocomplete="off" required>
        </div>
        <div class="pt-1">
          <button id="google-auth-btn" class="w-full inline-flex items-center justify-center px-3 py-1.5 border border-transparent text-sm font-medium rounded-md shadow-sm text-white bg-blue-600 hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-offset-2 focus:ring-blue-500 disabled:bg-gray-500 disabled:cursor-default transition-colors">Sign in with Google</button>
          <div id="google-auth-status" class="text-xs text-center text-zinc-400 pt-2"></div>
        </div>
        
        <!-- NEW: Help Guide Section -->
        <div class="pt-2 text-center">
          <span id="toggle-google-guide" class="text-xs text-blue-400 hover:text-blue-300 hover:underline cursor-pointer">How to get a Google Client ID?</span>
        </div>
        <div id="google-guide-content" class="hidden mt-2 p-3 bg-zinc-900 border border-zinc-700 rounded-lg max-h-48 overflow-y-auto text-xs text-zinc-300">
          <p class="font-bold mb-2">Follow these steps to create your own Client ID:</p>
          <ol class="list-decimal list-inside space-y-2">
            <li>Go to the <a href="https://console.cloud.google.com/" target="_blank" rel="noopener noreferrer" class="text-blue-400 hover:underline">Google Cloud Console</a> and create a new project (or select an existing one).</li>
            <li>In the search bar, find and enable the <strong>"Google Drive API"</strong> for your project.</li>
            <li>Go to "APIs & Services" > <strong>"OAuth consent screen"</strong>.
              <ul class="list-disc list-inside pl-4 mt-1 space-y-1">
                <li>Choose User Type: <strong>External</strong>.</li>
                <li>Fill in the required app name (e.g., "My TypingMind Sync"), user support email, and developer contact.</li>
                <li>Click "Save and Continue" through the "Scopes" and "Test Users" sections. You don't need to add anything here.</li>
                <li>Finally, click "Back to Dashboard" and <strong>"Publish App"</strong> to make it available for your own use.</li>
              </ul>
            </li>
            <li>Go to "APIs & Services" > <strong>"Credentials"</strong>.</li>
            <li>Click <strong>"+ Create Credentials"</strong> and select <strong>"OAuth client ID"</strong>.</li>
            <li>For Application type, select <strong>"Web application"</strong>.</li>
            <li>Under <strong>"Authorized JavaScript origins"</strong>, click "+ Add URI".
                <br>
                <strong class="text-amber-300">IMPORTANT:</strong> You MUST add the URL you use to access TypingMind. For example:
                <ul class="list-disc list-inside pl-4 mt-1">
                  <li>If you use the official web app: <code class="bg-zinc-700 p-1 rounded">https://www.typingmind.com</code></li>
                  <li>If you self-host: <code class="bg-zinc-700 p-1 rounded">http://localhost:3000</code> (or your custom domain)</li>
                </ul>
            </li>
            <li>Click "Create". A modal will appear with your <strong>Client ID</strong>. Copy it and paste it into the field above.</li>
          </ol>
        </div>
      </div>
    `;

    const setupEventListeners = (
      container,
      providerInstance,
      config,
      logger,
    ) => {
      container.querySelector("#google-client-id").value =
        config.get("googleClientId") || "";

      const googleAuthBtn = container.querySelector("#google-auth-btn");
      const googleAuthStatus = container.querySelector("#google-auth-status");
      const googleClientIdInput =
        container.querySelector("#google-client-id");

      const toggleGuideLink = container.querySelector("#toggle-google-guide");
      const guideContent = container.querySelector("#google-guide-content");

      toggleGuideLink.addEventListener("click", () => {
        guideContent.classList.toggle("hidden");
      });

      const updateAuthButtonState = () => {
        googleAuthBtn.disabled = !googleClientIdInput.value.trim();
        if (
          providerInstance &&
          providerInstance.isConfigured() &&
          window.gapi?.client.getToken()
        ) {
          googleAuthStatus.textContent = "Status: Signed in.";
          googleAuthStatus.style.color = "#22c55e";
        } else {
          googleAuthStatus.textContent = providerInstance?.isConfigured()
            ? "Status: Not signed in."
            : "Status: Client ID required.";
          googleAuthStatus.style.color = "";
        }
      };

      const handleGoogleAuth = async () => {
        const clientId = googleClientIdInput.value.trim();
        if (!clientId) {
          alert("Please enter a Google Client ID first.");
          return;
        }
        config.set("googleClientId", clientId);

        try {
          googleAuthBtn.disabled = true;
          googleAuthBtn.textContent = "Authenticating...";
          googleAuthStatus.textContent =
            "Please follow the Google sign-in prompt...";

          const tempProvider = new GoogleDriveService(
            config,
            providerInstance.crypto,
            logger,
          );
          await tempProvider.initialize();
          await tempProvider.handleAuthentication();

          googleAuthStatus.textContent =
            "✅ Authentication successful! Please Save & Verify.";
          googleAuthStatus.style.color = "#22c55e";
          googleAuthBtn.textContent = "Re-authenticate";
        } catch (error) {
          logger.log("error", "Google authentication failed", error);
          googleAuthStatus.textContent = `❌ Auth failed: ${error.message}`;
          googleAuthStatus.style.color = "#ef4444";
          googleAuthBtn.textContent = "Sign in with Google";
        } finally {
          googleAuthBtn.disabled = false;
        }
      };

      googleAuthBtn.addEventListener("click", handleGoogleAuth);
      googleClientIdInput.addEventListener("input", updateAuthButtonState);
      updateAuthButtonState();
    };

    return { html, setupEventListeners };
  }

  _isAuthError(error) {
    const apiError = error.result?.error || error.error || {};
    if (apiError.code === 401 || apiError.status === "UNAUTHENTICATED") {
      return true;
    }
    if (error.status === 401) {
      return true;
    }
    if (apiError.message?.toLowerCase().includes("invalid credentials")) {
      return true;
    }
    return false;
  }

  _isRateLimitError(error) {
    const apiError = error.result?.error || error.error || {};
    return (
      apiError.code === 403 &&
      apiError.message?.toLowerCase().includes("rate limit")
    );
  }

  _operationWithRetry(operation) {
    return retryAsync(operation, {
      maxRetries: 5,
      delay: 1000,
      isRetryable: (error) => {
        if (this._isAuthError(error)) {
          this.logger.log(
            "error",
            "Google Drive authentication token expired or invalid.",
          );
          this.clearStoredToken();
          if (gapi?.client) gapi.client.setToken(null);

          window.cloudSyncApp?.handleExpiredToken();

          return false;
        }
        return this._isRateLimitError(error);
      },
      onRetry: (error, attempt, delay) => {
        this.logger.log(
          "warning",
          `[Google Drive] Rate limit exceeded. Retrying in ${Math.round(
            delay / 1000,
          )}s... (Attempt ${attempt}/5)`,
        );
      },
    });
  }

  async _deleteFolderIfExists(path) {
    return this._operationWithRetry(async () => {
      const folderId = await this._getPathId(path, false);

      if (folderId) {
        this.logger.log(
          "info",
          `[Google Drive] Deleting existing backup folder to prevent duplication: "${path}"`,
        );
        await gapi.client.drive.files.delete({
          fileId: folderId,
        });

        const keysToDelete = [];
        for (const key of this.pathIdCache.keys()) {
          if (key === path || key.startsWith(path + "/")) {
            keysToDelete.push(key);
          }
        }
        for (const key of this.pathCreationPromises.keys()) {
          if (key === path || key.startsWith(path + "/")) {
            if (!keysToDelete.includes(key)) {
              keysToDelete.push(key);
            }
          }
        }

        keysToDelete.forEach((key) => {
          this.pathIdCache.delete(key);
          this.pathCreationPromises.delete(key);
        });

        this.pathIdCache.clear();
        this.pathCreationPromises.clear();

        this.logger.log(
          "info",
          `[Google Drive] Cleared ${keysToDelete.length} cache/promise entries for path: "${path}"`,
        );
      }
    });
  }

  isConfigured() {
    return !!this.config.get("googleClientId");
  }

  async initialize() {
    if (!this.isConfigured())
      throw new Error("Google Drive configuration incomplete");
    // Purge any legacy tokens persisted in localStorage.
    localStorage.removeItem("tcs_google_access_token");
    await this._loadGapiAndGis();

    await new Promise((resolve) => gapi.load("client", resolve));

    await gapi.client.load(
      "https://www.googleapis.com/discovery/v1/apis/drive/v3/rest",
    );

    await gapi.client.init({});

    this.tokenClient = google.accounts.oauth2.initTokenClient({
      client_id: this.config.get("googleClientId"),
      scope: this.DRIVE_SCOPES,
      callback: () => {},
    });
  }

  _storeToken(tokenResponse) {
    if (!tokenResponse.access_token) return;

    const tokenToStore = { ...tokenResponse, iat: Date.now() };

    this.tokenCache = tokenToStore;
    this.logger.log("success", "Google Drive token cached for this session.");
  }

  clearStoredToken() {
    this.tokenCache = null;
    localStorage.removeItem("tcs_google_access_token"); // legacy cleanup only
  }

  async _loadScript(id, src) {
    if (document.getElementById(id)) return;
    return new Promise((resolve, reject) => {
      const script = document.createElement("script");
      script.id = id;
      script.src = src;
      script.async = true;
      script.defer = true;
      script.onload = resolve;
      script.onerror = reject;
      document.head.appendChild(script);
    });
  }

  async _loadGapiAndGis() {
    if (this.gapiReady && this.gisReady) return;
    await this._loadScript(
      "gapi-client-script",
      "https://apis.google.com/js/api.js",
    );
    await this._loadScript(
      "gis-client-script",
      "https://accounts.google.com/gsi/client",
    );
    this.gapiReady = true;
    this.gisReady = true;
  }

  async handleAuthentication(options = { interactive: false }) {
    if (!this.isConfigured() || !this.tokenClient) {
      throw new Error("Google Drive is not configured or initialized.");
    }

    const token = gapi.client.getToken();

    if (token?.access_token) {
      const isExpired =
        Date.now() > token.iat + token.expires_in * 1000 - 5 * 60 * 1000;
      if (!isExpired) {
        return Promise.resolve();
      }
      this.logger.log(
        "info",
        "Access token is expired, attempting silent refresh.",
      );
    }

    return new Promise((resolve, reject) => {
      const callback = (tokenResponse) => {
        if (tokenResponse.error) {
          this.logger.log("error", "Google Auth Error", tokenResponse);
          if (options.interactive) {
            reject(
              new Error(
                tokenResponse.error_description || "Authentication failed.",
              ),
            );
          } else {
            this.logger.log(
              "warning",
              "Silent token refresh failed. User interaction will be required.",
            );
            resolve();
          }
          return;
        }

        this._storeToken(tokenResponse);
        this.logger.log("success", "Google Drive authentication successful.");
        resolve();
      };

      this.tokenClient.callback = callback;
      const prompt = options.interactive ? "consent" : "";
      this.tokenClient.requestAccessToken({ prompt: prompt });
    });
  }

  async _getAppFolderId() {
    return this._operationWithRetry(async () => {
      if (this.pathIdCache.has(this.APP_FOLDER_NAME)) {
        return this.pathIdCache.get(this.APP_FOLDER_NAME);
      }

      const response = await gapi.client.drive.files.list({
        q: `mimeType='application/vnd.google-apps.folder' and name='${this.APP_FOLDER_NAME}' and trashed=false`,
        fields: "files(id, name)",
        spaces: "drive",
      });

      if (response.result.error) throw response;

      if (response.result.files.length > 0) {
        const folderId = response.result.files[0].id;
        this.pathIdCache.set(this.APP_FOLDER_NAME, folderId);
        return folderId;
      } else {
        this.logger.log(
          "info",
          `App folder '${this.APP_FOLDER_NAME}' not found, creating it.`,
        );
        const fileMetadata = {
          name: this.APP_FOLDER_NAME,
          mimeType: "application/vnd.google-apps.folder",
        };
        const createResponse = await gapi.client.drive.files.create({
          resource: fileMetadata,
          fields: "id",
        });

        if (createResponse.result.error) throw createResponse;

        const folderId = createResponse.result.id;
        this.pathIdCache.set(this.APP_FOLDER_NAME, folderId);
        return folderId;
      }
    });
  }

  async _getPathId(path, createIfNotExists = false) {
    if (this.pathIdCache.has(path)) {
      return this.pathIdCache.get(path);
    }

    if (this.pathCreationPromises.has(path)) {
      this.logger.log(
        "info",
        `[Google Drive] Awaiting in-flight creation for path: "${path}"`,
      );
      return this.pathCreationPromises.get(path);
    }

    const promise = this._operationWithRetry(async () => {
      if (this.pathIdCache.has(path)) return this.pathIdCache.get(path);

      const parts = path.split("/").filter((p) => p);
      let parentId = await this._getAppFolderId();
      let currentPath = this.APP_FOLDER_NAME;

      for (const part of parts) {
        currentPath += `/${part}`;
        if (this.pathIdCache.has(currentPath)) {
          parentId = this.pathIdCache.get(currentPath);
          continue;
        }

        const response = await gapi.client.drive.files.list({
          q: `mimeType='application/vnd.google-apps.folder' and name='${part}' and '${parentId}' in parents and trashed=false`,
          fields: "files(id)",
          spaces: "drive",
        });

        if (response.result.error) throw response;

        if (response.result.files.length > 0) {
          parentId = response.result.files[0].id;
          this.pathIdCache.set(currentPath, parentId);
        } else if (createIfNotExists) {
          this.logger.log(
            "info",
            `Creating folder '${part}' inside parent ID ${parentId}.`,
          );
          const fileMetadata = {
            name: part,
            mimeType: "application/vnd.google-apps.folder",
            parents: [parentId],
          };
          const createResponse = await gapi.client.drive.files.create({
            resource: fileMetadata,
            fields: "id",
          });
          if (createResponse.result.error) throw createResponse;
          parentId = createResponse.result.id;
          this.pathIdCache.set(currentPath, parentId);
        } else {
          return null;
        }
      }
      return parentId;
    });

    this.pathCreationPromises.set(path, promise);

    try {
      const pathId = await promise;
      if (pathId) {
        this.pathIdCache.set(path, pathId);
      }
      return pathId;
    } finally {
      this.pathCreationPromises.delete(path);
    }
  }

  async _getFileMetadata(path) {
    return this._operationWithRetry(async () => {
      const parts = path.split("/").filter((p) => p);
      const filename = parts.pop();
      const folderPath = parts.join("/");

      const parentId = await this._getPathId(folderPath);
      if (!parentId) return null;

      const queryParams = new URLSearchParams({
        q: `name='${filename}' and '${parentId}' in parents and trashed=false`,
        fields: "files(id, name, size, modifiedTime)",
        spaces: "drive",
      });

      const response = await fetch(
        `https://www.googleapis.com/drive/v3/files?${queryParams.toString()}`,
        {
          method: "GET",
          headers: new Headers({
            Authorization: "Bearer " + gapi.client.getToken().access_token,
          }),
        },
      );

      if (!response.ok) {
        const errorBody = await response.json();
        this.logger.log(
          "error",
          `Google Drive file list failed for ${path}`,
          errorBody,
        );
        throw errorBody;
      }

      const result = await response.json();
      return result.files.length > 0 ? result.files[0] : null;
    });
  }

  async upload(key, data, isMetadata = false, itemKey = null) {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const parts = key.split("/").filter((p) => p);
      const filename = parts.pop();
      const folderPath = parts.join("/");

      const parentId = await this._getPathId(folderPath, true);
      const existingFile = await this._getFileMetadata(key);

      const body = isMetadata
        ? JSON.stringify(data)
        : key.startsWith("attachments/")
          ? await this.crypto.encryptBytes(data)
          : await this.crypto.encrypt(data, itemKey || key);
      const blob = new Blob([body], {
        type: isMetadata ? "application/json" : "application/octet-stream",
      });

      const metadata = {
        name: filename,
        mimeType: isMetadata
          ? "application/json"
          : "application/octet-stream",
      };
      if (!existingFile) {
        metadata.parents = [parentId];
      }

      const formData = new FormData();
      formData.append(
        "metadata",
        new Blob([JSON.stringify(metadata)], { type: "application/json" }),
      );
      formData.append("file", blob);

      const uploadUrl = existingFile
        ? `https://www.googleapis.com/upload/drive/v3/files/${existingFile.id}?uploadType=multipart`
        : "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart";

      const method = existingFile ? "PATCH" : "POST";

      const response = await fetch(uploadUrl, {
        method: method,
        headers: new Headers({
          Authorization: "Bearer " + gapi.client.getToken().access_token,
        }),
        body: formData,
      });

      const result = await response.json();
      if (result.error) {
        this.logger.log(
          "error",
          `Google Drive upload failed for ${key}`,
          result.error,
        );
        throw result;
      }

      const etag = response.headers.get("ETag") || result.etag;

      this.logger.log("success", `Uploaded ${key} to Google Drive`, {
        ETag: etag,
      });
      return { ETag: etag, ...result };
    });
  }

  async download(key, isMetadata = false) {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const file = await this._getFileMetadata(key);
      if (!file) {
        const error = new Error(`File not found in Google Drive: ${key}`);
        error.code = "NoSuchKey";
        error.statusCode = 404;
        throw error;
      }

      const response = await fetch(
        `https://www.googleapis.com/drive/v3/files/${file.id}?alt=media`,
        {
          method: "GET",
          headers: new Headers({
            Authorization: "Bearer " + gapi.client.getToken().access_token,
          }),
        },
      );

      if (!response.ok) {
        const errorBody = await response.json();
        this.logger.log(
          "error",
          `Google Drive download failed for ${key}`,
          errorBody,
        );
        throw errorBody;
      }

      if (isMetadata) {
        return await response.json();
      } else {
        const isAttachment = key.startsWith("attachments/");
        const encryptedBuffer = await response.arrayBuffer();
        const bodyBytes = new Uint8Array(encryptedBuffer);

        if (isAttachment) {
          return await this.crypto.decryptBytes(bodyBytes);
        } else {
          return await this.crypto.decrypt(bodyBytes);
        }
      }
    });
  }

  async delete(key) {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const file = await this._getFileMetadata(key);
      if (!file) {
        this.logger.log("warning", `File to delete not found: ${key}`);
        return;
      }

      const response = await gapi.client.drive.files.delete({
        fileId: file.id,
      });
      if (
        response.result &&
        typeof response.result === "object" &&
        Object.keys(response.result).length > 0
      ) {
      } else if (response.status >= 400) {
        throw {
          result: {
            error: response.body
              ? JSON.parse(response.body)
              : { message: "Delete failed" },
          },
        };
      }

      this.logger.log("success", `Deleted ${key} from Google Drive.`);
    });
  }

  async deleteFolder(folderPath) {
    return this._operationWithRetry(async () => {
      this.logger.log(
        "info",
        `[Google Drive] Deleting folder: ${folderPath}`,
      );

      const folderId = await this._getPathId(folderPath, false);

      if (!folderId) {
        this.logger.log(
          "warning",
          `[Google Drive] Folder to delete not found: ${folderPath}`,
        );
        return;
      }

      await gapi.client.drive.files.delete({
        fileId: folderId,
      });

      const keysToClear = Array.from(this.pathIdCache.keys()).filter(
        (key) => key === folderPath || key.startsWith(folderPath + "/"),
      );

      keysToClear.forEach((key) => {
        this.pathIdCache.delete(key);
        this.pathCreationPromises.delete(key);
      });

      this.logger.log(
        "success",
        `[Google Drive] Deleted folder ${folderPath} and cleared ${keysToClear.length} cache entries.`,
      );
    });
  }

  async list(prefix = "") {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const parentId = await this._getPathId(prefix);
      if (!parentId) return [];

      let pageToken = null;
      const allFiles = [];
      do {
        const response = await gapi.client.drive.files.list({
          q: `'${parentId}' in parents and trashed=false`,
          fields: "nextPageToken, files(id, name, size, modifiedTime)",
          spaces: "drive",
          pageSize: 1000,
          pageToken: pageToken,
        });

        if (response.result.error) throw response;

        allFiles.push(...response.result.files);
        pageToken = response.result.nextPageToken;
      } while (pageToken);

      return allFiles.map((file) => ({
        Key: `${prefix}${file.name}`,
        LastModified: new Date(file.modifiedTime),
        Size: file.size,
      }));
    });
  }

  async downloadWithResponse(key) {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const file = await this._getFileMetadata(key);
      if (!file) {
        const error = new Error(`File not found in Google Drive: ${key}`);
        error.code = "NoSuchKey";
        error.statusCode = 404;
        throw error;
      }

      const response = await fetch(
        `https://www.googleapis.com/drive/v3/files/${file.id}?alt=media`,
        {
          method: "GET",
          headers: new Headers({
            Authorization: "Bearer " + gapi.client.getToken().access_token,
          }),
        },
      );

      if (!response.ok) {
        const errorBody = await response.json();
        this.logger.log(
          "error",
          `Google Drive download failed for ${key}`,
          errorBody,
        );
        throw errorBody;
      }

      const etag = response.headers.get("ETag");
      const body = await response.text();

      return {
        Body: body,
        ...file,
        ETag: file.modifiedTime,
      };
    });
  }

  async copyObject(sourceKey, destinationKey) {
    return this._operationWithRetry(async () => {
      await this.handleAuthentication();
      const sourceFile = await this._getFileMetadata(sourceKey);
      if (!sourceFile) throw new Error(`Source file not found: ${sourceKey}`);

      const destParts = destinationKey.split("/").filter((p) => p);
      const destFilename = destParts.pop();
      const destFolderPath = destParts.join("/");

      const destParentId = await this._getPathId(destFolderPath, true);

      const copyMetadata = {
        name: destFilename,
        parents: [destParentId],
      };

      const response = await gapi.client.drive.files.copy({
        fileId: sourceFile.id,
        resource: copyMetadata,
      });

      if (response.result.error) throw response;

      this.logger.log("success", `Copied ${sourceKey} → ${destinationKey}`);
      return response.result;
    });
  }

  async verify() {
    this.logger.log("info", "Verifying Google Drive connection...");
    await this.handleAuthentication({ interactive: true });
    await this._getAppFolderId();
    this.logger.log("success", "Google Drive connection verified.");
  }

  async ensurePathExists(path) {
    this.logger.log("info", `[Google Drive] Ensuring path exists: "${path}"`);
    await this._getPathId(path, true);
    this.logger.log("info", `[Google Drive] Path confirmed: "${path}"`);
  }
}
