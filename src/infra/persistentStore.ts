import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import type { PersistentKvLike } from "../config/env.ts";

interface Entry { value: unknown; expiresAt: number; }
const DEFAULT_FLUSH_WINDOW_MS = 200;

export class JsonTtlStore implements PersistentKvLike {
  private readonly entries = new Map<string, Entry>();
  private loaded?: Promise<void>;
  private writeChain: Promise<void> = Promise.resolve();
  private flushing?: Promise<void>;
  private timer?: ReturnType<typeof setTimeout>;
  private dirty = false;

  constructor(
    private readonly filePath: string,
    private readonly defaultTtlMs = 30 * 24 * 60 * 60 * 1000,
    private readonly flushWindowMs = DEFAULT_FLUSH_WINDOW_MS
  ) {}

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
      this.schedulePersist();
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
    this.schedulePersist();
  }

  async delete(key: string): Promise<void> {
    await this.load();
    if (this.entries.delete(key)) this.schedulePersist();
  }

  private schedulePersist(): void {
    this.dirty = true;
    if (this.timer) clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.flush().catch(error => console.error("[store] Cache persistence failed:", error instanceof Error ? error.message : error));
    }, Math.max(0, this.flushWindowMs));
    this.timer.unref?.();
  }

  private pruneExpiredEntries(now = Date.now()): void {
    for (const [key, entry] of this.entries) {
      if (entry.expiresAt <= now) this.entries.delete(key);
    }
  }

  async flush(): Promise<void> {
    if (this.timer) { clearTimeout(this.timer); this.timer = undefined; }
    if (this.flushing) {
      await this.flushing;
      if (this.dirty) return this.flush();
      return;
    }
    if (!this.dirty) { await this.writeChain; return; }
    this.dirty = false;
    this.pruneExpiredEntries();
    const snapshot = JSON.stringify(Object.fromEntries(this.entries));
    const temporary = this.filePath + "." + process.pid + ".tmp";
    const operation = this.writeChain.catch(() => {}).then(async () => {
      await mkdir(dirname(this.filePath), { recursive: true });
      await writeFile(temporary, snapshot, { mode: 0o600 });
      await rename(temporary, this.filePath);
    });
    this.writeChain = operation;
    this.flushing = operation;
    try { await operation; }
    catch (error) { this.dirty = true; throw error; }
    finally { this.flushing = undefined; }
    if (this.dirty) await this.flush();
  }
}
