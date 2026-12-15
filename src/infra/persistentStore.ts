import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import type { PersistentKvLike } from "../config/env.ts";

interface Entry { value: unknown; expiresAt: number; }

export class JsonTtlStore implements PersistentKvLike {
  private readonly entries = new Map<string, Entry>();
  private loaded?: Promise<void>;
  private writes: Promise<void> = Promise.resolve();

  constructor(private readonly filePath: string, private readonly defaultTtlMs = 30 * 24 * 60 * 60 * 1000) {}

  private async load(): Promise<void> {
    if (!this.loaded) this.loaded = (async () => {
      try {
        const parsed: unknown = JSON.parse(await readFile(this.filePath, "utf8"));
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          for (const [key, raw] of Object.entries(parsed)) {
            if (!raw || typeof raw !== "object") continue;
            const entry = raw as Partial<Entry>;
            if (typeof entry.expiresAt === "number" && entry.expiresAt > Date.now() &&
                Object.prototype.hasOwnProperty.call(entry, "value")) {
              this.entries.set(key, { value: entry.value, expiresAt: entry.expiresAt });
            }
          }
        }
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
          console.error("[store] Cache file could not be read; starting empty:", (error as Error).message);
        }
      }
    })();
    await this.loaded;
  }

  async get(key: string, type: "json" | "text" = "json"): Promise<unknown> {
    await this.load();
    const entry = this.entries.get(key);
    if (!entry) return null;
    if (entry.expiresAt <= Date.now()) {
      this.entries.delete(key);
      await this.persist();
      return null;
    }
    if (type === "text" && typeof entry.value === "string") return entry.value;
    return entry.value;
  }

  async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
    await this.load();
    let parsed: unknown;
    try { parsed = JSON.parse(value); } catch { parsed = value; }
    const ttl = typeof options?.expirationTtl === "number" ? Math.max(1, options.expirationTtl) * 1000 : this.defaultTtlMs;
    this.entries.set(key, { value: parsed, expiresAt: Date.now() + ttl });
    await this.persist();
  }

  private persist(): Promise<void> {
    this.writes = this.writes.then(async () => {
      await mkdir(dirname(this.filePath), { recursive: true });
      const now = Date.now();
      for (const [key, value] of this.entries) if (value.expiresAt <= now) this.entries.delete(key);
      const temporary = this.filePath + "." + process.pid + ".tmp";
      await writeFile(temporary, JSON.stringify(Object.fromEntries(this.entries)), { mode: 0o600 });
      await rename(temporary, this.filePath);
    }).catch(error => {
      console.error("[store] Cache persistence failed:", error instanceof Error ? error.message : error);
    });
    return this.writes;
  }
}
