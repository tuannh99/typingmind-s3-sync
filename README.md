# TypingMind S3 Sync

Sync your [TypingMind.com](https://typingmind.com) chats to your own S3-compatible storage.

## Features

- Automatic sync to S3-compatible storage (Cloudflare R2, Tigris, AWS S3, etc.)
- End-to-end encryption (AES-256-GCM) - your data is encrypted before leaving your browser
- Backup and restore with named snapshots
- Multi-tab coordination (only one tab syncs at a time)
- Works with TypingMind's custom JS feature

## Recommended Storage Providers

- **[Cloudflare R2](https://developers.cloudflare.com/r2/)** - Free egress, S3-compatible, reputable network, generous free tier
- **[Tigris](https://www.tigrisdata.com/)** - Fast, globally distributed, free egress, S3-compatible

## Installation

1. Build the script (see below) or use the pre-built `dist/cloudsync.js`
2. Publish the sync anywhere publicly accessible. Can be localhost if preferred. Mind the CORS policy.
3. In TypingMind, go to Settings > Extensions > Fill in the extension URL
4. Reload the page
5. Fill in the S3-compatible credentials for the first time

## Configuration

Click the **Sync** button that appears in the TypingMind interface to configure:

- **Bucket Name** - Your S3 bucket name
- **Region** - AWS region (e.g., `auto` for R2, `us-east-1` for AWS)
- **Access Key** - Your access key ID
- **Secret Key** - Your secret access key
- **Endpoint** - S3-compatible endpoint URL (required for R2, Tigris, etc.)
- **Encryption Key** - A strong key to encrypt your data (keep this safe!)

## Security & Privacy

Your credentials and encryption keys are protected with multiple layers of security:

### Credential Storage Options

- **Session Only** - Credentials stored in browser session storage, cleared when you close the browser
- **Device + Passphrase** - Credentials encrypted with your passphrase and stored persistently. You'll need to enter the passphrase when reopening the browser.

### Encryption

- All chat data is encrypted with AES-256-GCM before upload
- Encryption uses PBKDF2 key derivation with 250,000 iterations
- Your encryption key never leaves your browser unencrypted

### Password Manager Recommendation

For convenience, especially on mobile, use a password manager like [1Password](https://1password.com), [Bitwarden](https://bitwarden.com), or similar. This makes entering your passphrase trivial - just autofill instead of typing a long passphrase.

## Build from Source

```bash
npm install
npm run build
```

Output: `dist/cloudsync.js`

## Acknowledgments

Based on [typingmind-cloud-backup](https://github.com/itcon-pty-au/typingmind-cloud-backup) by itcon-pty-au.

## License

MIT - See [LICENSE](LICENSE) file.
