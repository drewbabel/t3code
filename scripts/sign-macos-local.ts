// Plain async signing hook
// oxlint-disable effecttsgo/node-builtin-import
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import type { SignOptions } from "@electron/osx-sign";

import sign from "./sign-macos.ts";

const APP_ENTITLEMENTS = [
  "com.apple.security.cs.allow-jit",
  "com.apple.security.cs.allow-unsigned-executable-memory",
  "com.apple.security.cs.disable-library-validation",
  "com.apple.security.automation.apple-events",
  "com.apple.security.device.camera",
  "com.apple.security.device.audio-input",
];

export default async function signLocally(options: SignOptions): Promise<void> {
  const directory = process.env.T3CODE_MACOS_LOCAL_SIGNING_DIR;
  if (!directory) throw new Error("T3CODE_MACOS_LOCAL_SIGNING_DIR is not set");
  const keychain = NodePath.join(directory, "signing.keychain-db");
  const password = NodeFS.readFileSync(NodePath.join(directory, "password"), "utf8").trim();
  const unlocked = NodeChildProcess.spawnSync("/usr/bin/security", ["-i"], {
    input: `unlock-keychain -p ${password} "${keychain}"\n`,
    stdio: ["pipe", "ignore", "ignore"],
  });
  if (unlocked.status !== 0) throw new Error(`Could not unlock ${keychain}`);
  const certificate = new NodeCrypto.X509Certificate(
    NodeFS.readFileSync(NodePath.join(directory, "cert.pem")),
  );
  const { HOME } = process.env;
  process.env.HOME = NodePath.join(directory, "home");
  try {
    await sign({
      ...options,
      identity: certificate.fingerprint.replaceAll(":", ""),
      identityValidation: false,
      keychain,
      preAutoEntitlements: false,
      optionsForFile: (file, codeDirectory) => ({
        ...options.optionsForFile?.(file, codeDirectory),
        timestamp: "none",
        ...(file === options.app ? { entitlements: APP_ENTITLEMENTS } : {}),
      }),
    });
  } finally {
    process.env.HOME = HOME;
  }
}
