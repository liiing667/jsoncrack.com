import { FileFormat } from "../../enums/file.enum";

export type EditorSessionSnapshot = {
  content: string;
  format: FileFormat;
  updatedAt: number;
};

const DATABASE_NAME = "jsoncrack-editor-session";
const DATABASE_VERSION = 1;
const STORE_NAME = "sessions";
const RECORD_KEY = "active";

const CACHE_NAME = "jsoncrack-editor-session";
const CACHE_URL = "/__jsoncrack_editor_session__";

const SESSION_CONTENT_KEY = "content";
const SESSION_FORMAT_KEY = "format";
const SESSION_UPDATED_AT_KEY = "contentUpdatedAt";

const formats = new Set<unknown>(Object.values(FileFormat));

const isFileFormat = (value: unknown): value is FileFormat => formats.has(value);

let databasePromise: Promise<IDBDatabase | null> | null = null;

const getDatabase = (): IDBFactory | null => {
  try {
    return typeof indexedDB === "undefined" ? null : indexedDB;
  } catch {
    return null;
  }
};

const openDatabase = (): Promise<IDBDatabase | null> => {
  if (!databasePromise) {
    const factory = getDatabase();
    if (!factory) return Promise.resolve(null);

    databasePromise = new Promise<IDBDatabase | null>(resolve => {
      try {
        const request = factory.open(DATABASE_NAME, DATABASE_VERSION);

        request.onupgradeneeded = () => {
          const database = request.result;
          if (!database.objectStoreNames.contains(STORE_NAME)) {
            database.createObjectStore(STORE_NAME);
          }
        };

        request.onsuccess = () => resolve(request.result);
        request.onerror = () => resolve(null);
        request.onblocked = () => resolve(null);
      } catch {
        resolve(null);
      }
    });
  }

  return databasePromise;
};

const normalizeSnapshot = (value: unknown): EditorSessionSnapshot | null => {
  if (!value || typeof value !== "object") return null;

  const candidate = value as Partial<EditorSessionSnapshot>;
  if (typeof candidate.content !== "string") return null;

  return {
    content: candidate.content,
    format: isFileFormat(candidate.format) ? candidate.format : FileFormat.JSON,
    updatedAt:
      typeof candidate.updatedAt === "number" && Number.isFinite(candidate.updatedAt)
        ? candidate.updatedAt
        : 0,
  };
};

const readCachedSnapshot = (): EditorSessionSnapshot | null => {
  try {
    const content = window.sessionStorage.getItem(SESSION_CONTENT_KEY);
    if (content === null) return null;

    const format = window.sessionStorage.getItem(SESSION_FORMAT_KEY);
    const updatedAt = window.sessionStorage.getItem(SESSION_UPDATED_AT_KEY);

    return {
      content,
      format: isFileFormat(format) ? format : FileFormat.JSON,
      updatedAt: updatedAt ? Number(updatedAt) || 0 : 0,
    };
  } catch {
    return null;
  }
};

const writeCachedSnapshot = (snapshot: EditorSessionSnapshot) => {
  try {
    // This cache is only an optimization for the fast (and synchronous) restore path.
    // IndexedDB is the source of truth and can hold documents that exceed the Web
    // Storage quota. Never let a quota error abort the IndexedDB write.
    window.sessionStorage.setItem(SESSION_CONTENT_KEY, snapshot.content);
    window.sessionStorage.setItem(SESSION_FORMAT_KEY, snapshot.format);
    window.sessionStorage.setItem(SESSION_UPDATED_AT_KEY, String(snapshot.updatedAt));
  } catch {
    // Quota exceeded or storage disabled. The IndexedDB copy is still written below.
  }
};

const readIndexedDbSnapshot = async (): Promise<EditorSessionSnapshot | null> => {
  const database = await openDatabase();
  if (!database) return null;

  try {
    return await new Promise<EditorSessionSnapshot | null>(resolve => {
      const transaction = database.transaction(STORE_NAME, "readonly");
      const request = transaction.objectStore(STORE_NAME).get(RECORD_KEY);

      request.onsuccess = () => resolve(normalizeSnapshot(request.result));
      request.onerror = () => resolve(null);
      transaction.onabort = () => resolve(null);
    });
  } catch {
    return null;
  }
};

const writeIndexedDbSnapshot = async (snapshot: EditorSessionSnapshot): Promise<boolean> => {
  const database = await openDatabase();
  if (!database) return false;

  try {
    await new Promise<void>((resolve, reject) => {
      const transaction = database.transaction(STORE_NAME, "readwrite");
      transaction.objectStore(STORE_NAME).put(snapshot, RECORD_KEY);

      transaction.oncomplete = () => resolve();
      transaction.onerror = () => reject(transaction.error);
      transaction.onabort = () => reject(transaction.error);
    });

    return true;
  } catch {
    return false;
  }
};

const readCacheApiSnapshot = async (): Promise<EditorSessionSnapshot | null> => {
  if (typeof caches === "undefined") return null;

  try {
    const cache = await caches.open(CACHE_NAME);
    const response = await cache.match(CACHE_URL);
    if (!response) return null;

    return normalizeSnapshot(await response.json());
  } catch {
    return null;
  }
};

const writeCacheApiSnapshot = async (snapshot: EditorSessionSnapshot): Promise<boolean> => {
  if (typeof caches === "undefined") return false;

  try {
    const cache = await caches.open(CACHE_NAME);
    await cache.put(
      CACHE_URL,
      new Response(JSON.stringify(snapshot), {
        headers: { "content-type": "application/json" },
      })
    );
    return true;
  } catch {
    return false;
  }
};

const latestSnapshot = (
  left: EditorSessionSnapshot | null,
  right: EditorSessionSnapshot | null
) => {
  if (!left) return right;
  if (!right) return left;

  // A newer session cache wins over a stale IndexedDB record (for example when
  // a large write previously failed but a small write succeeded).
  return right.updatedAt > left.updatedAt ? right : left;
};

export const loadEditorSession = async (): Promise<EditorSessionSnapshot | null> => {
  const cached = readCachedSnapshot();
  const [indexedDbSnapshot, cacheApiSnapshot] = await Promise.all([
    readIndexedDbSnapshot(),
    readCacheApiSnapshot(),
  ]);

  return latestSnapshot(cached, latestSnapshot(indexedDbSnapshot, cacheApiSnapshot));
};

let pendingSnapshot: EditorSessionSnapshot | null = null;
let pendingSequence = 0;
let handledSequence = -1;
let flushScheduled = false;
let flushing = false;

const flushPendingSnapshot = async () => {
  if (flushing) return;
  flushing = true;

  try {
    while (pendingSnapshot && handledSequence !== pendingSequence) {
      const sequence = pendingSequence;
      const snapshot = pendingSnapshot;

      handledSequence = sequence;

      const indexedDbWritten = await writeIndexedDbSnapshot(snapshot);
      if (!indexedDbWritten) {
        // IndexedDB can be blocked (for example by another tab upgrading the
        // database) or unavailable. Cache Storage has a separate backing store
        // and is still able to hold documents larger than Web Storage's quota.
        await writeCacheApiSnapshot(snapshot);
      }
    }
  } finally {
    flushing = false;

    if (pendingSnapshot && handledSequence !== pendingSequence && !flushScheduled) {
      flushScheduled = true;
      queueMicrotask(() => {
        flushScheduled = false;
        void flushPendingSnapshot();
      });
    }
  }
};

export const saveEditorSession = (content: string, format: FileFormat) => {
  const snapshot: EditorSessionSnapshot = {
    content,
    format,
    updatedAt: Date.now(),
  };

  pendingSnapshot = snapshot;
  pendingSequence += 1;

  // Keep the synchronous Web Storage copy for the existing small-document
  // restore path. It is allowed to fail when the document is close to the quota.
  writeCachedSnapshot(snapshot);

  if (!flushScheduled) {
    flushScheduled = true;
    queueMicrotask(() => {
      flushScheduled = false;
      void flushPendingSnapshot();
    });
  }
};
