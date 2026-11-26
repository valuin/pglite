import { SnapshotError } from './errors.js'
import type { PGliteSnapshot } from './interface.js'
import type { PostgresMod } from './postgresMod.js'
import type { Parser, Serializer } from './types.js'

interface MemfsNodeOps {
  getattr?: (node: MemfsNode) => unknown
  setattr?: (node: MemfsNode, attr: Record<string, unknown>) => void
  mknod?: (
    parent: MemfsNode,
    name: string,
    mode: number,
    dev: number,
  ) => MemfsNode
  rename?: (oldNode: MemfsNode, newDir: MemfsNode, newName: string) => void
  unlink?: (parent: MemfsNode, name: string) => void
  rmdir?: (parent: MemfsNode, name: string) => void
  symlink?: (parent: MemfsNode, newName: string, oldPath: string) => MemfsNode
}

interface MemfsStreamOps {
  read?: (
    stream: MemfsStream,
    buffer: Uint8Array,
    offset: number,
    length: number,
    position: number,
  ) => number
  write?: (
    stream: MemfsStream,
    buffer: Uint8Array,
    offset: number,
    length: number,
    position: number,
    canOwn?: boolean,
  ) => number
}

interface MemfsNode {
  id: number
  name: string
  mode: number
  rdev: number
  atime: number
  mtime: number
  ctime: number
  parent: MemfsNode
  usedBytes?: number
  contents?: Uint8Array | Record<string, MemfsNode>
  link?: string
  node_ops: MemfsNodeOps
  stream_ops: MemfsStreamOps
}

interface MemfsStream {
  fd: number
  path: string
  flags: number
  position: number
  seekable: boolean
  error: boolean
  node: MemfsNode
  stream_ops: MemfsStreamOps
  ungotten: number[]
}

interface MemfsOpsTable {
  dir: {
    node: MemfsNodeOps
  }
  file: {
    node: MemfsNodeOps
    stream: MemfsStreamOps
  }
}

interface EmscriptenMemfs {
  ops_table?: MemfsOpsTable | null
  node_ops?: MemfsNodeOps
  stream_ops?: MemfsStreamOps
  createNode?: (
    parent: MemfsNode | null,
    name: string,
    mode: number,
    dev?: number,
  ) => MemfsNode
}

interface EmscriptenFsRuntime {
  streams: Array<MemfsStream | null>
  isDir: (mode: number) => boolean
  isFile: (mode: number) => boolean
  isLink: (mode: number) => boolean
  lookupPath: (
    path: string,
    opts?: { follow?: boolean; follow_mount?: boolean },
  ) => { path: string; node: MemfsNode }
  mkdir: (path: string, mode?: number) => void
  rmdir: (path: string) => void
  unlink: (path: string) => void
  symlink: (oldPath: string, newPath: string) => void
  writeFile: (path: string, data: Uint8Array, opts?: { mode?: number }) => void
  close: (stream: MemfsStream) => void
  createStream: (
    stream: {
      node: MemfsNode
      path: string
      flags: number
      seekable: boolean
      position: number
      stream_ops: MemfsStreamOps
      ungotten: number[]
      error: boolean
    },
    fd: number,
  ) => MemfsStream
}

interface FileSnapshotEntry {
  data: Uint8Array
  usedBytes: number
  mode: number
  atime: number
  mtime: number
  ctime: number
  version: number
}

interface DirSnapshotEntry {
  mode: number
  atime: number
  mtime: number
  ctime: number
}

interface SymlinkSnapshotEntry {
  link: string
  mode: number
  atime: number
  mtime: number
  ctime: number
}

interface OpenFdSnapshotEntry {
  fd: number
  path: string
  flags: number
  position: number
  unlinked: boolean
  unlinkedFile?: Omit<FileSnapshotEntry, 'version'>
}

export interface SnapshotJsState {
  notifyListeners: Map<string, Set<(payload: string) => void>>
  globalNotifyListeners: Set<(channel: string, payload: string) => void>
  parsers: Record<number | string, Parser>
  serializers: Record<number | string, Serializer>
  extensionStates: unknown[]
}

interface SnapshotRecord {
  owner: object
  disposed: boolean
  heap: Uint8Array | null
  heapByteLength: number
  fileCount: number
  dataDirByteLength: number
  files: Map<string, FileSnapshotEntry>
  dirs: Map<string, DirSnapshotEntry>
  symlinks: Map<string, SymlinkSnapshotEntry>
  openFds: OpenFdSnapshotEntry[]
  loadedDylibs: Set<string>
  jsState: SnapshotJsState
}

const snapshotRecords = new WeakMap<PGliteSnapshot, SnapshotRecord>()

class PGliteMemorySnapshot implements PGliteSnapshot {
  readonly #record: SnapshotRecord
  readonly #onDispose: (record: SnapshotRecord) => void

  constructor(
    record: SnapshotRecord,
    onDispose: (record: SnapshotRecord) => void,
  ) {
    this.#record = record
    this.#onDispose = onDispose
    snapshotRecords.set(this, record)
  }

  get heapByteLength(): number {
    return this.#record.heapByteLength
  }

  get fileCount(): number {
    return this.#record.fileCount
  }

  get dataDirByteLength(): number {
    return this.#record.dataDirByteLength
  }

  get disposed(): boolean {
    return this.#record.disposed
  }

  dispose(): void {
    if (this.#record.disposed) return
    this.#record.disposed = true
    this.#record.heap = null
    this.#record.files.clear()
    this.#record.dirs.clear()
    this.#record.symlinks.clear()
    this.#record.openFds.length = 0
    this.#record.jsState.notifyListeners.clear()
    this.#record.jsState.globalNotifyListeners.clear()
    this.#record.jsState.extensionStates.length = 0
    this.#onDispose(this.#record)
  }

  [Symbol.dispose](): void {
    this.dispose()
  }
}

function getRuntimeFs(mod: PostgresMod): EmscriptenFsRuntime {
  return mod.FS as unknown as EmscriptenFsRuntime
}

function getRuntimeMemfs(mod: PostgresMod): EmscriptenMemfs | undefined {
  return mod.MEMFS as unknown as EmscriptenMemfs | undefined
}

/**
 * Tracks MEMFS file and directory mutations per PGlite instance using
 * monotonic node version numbers rather than millisecond-resolution `mtime`.
 *
 * This guarantees 100% sound dirty detection even across rapid sub-millisecond
 * writes, truncations, renames, and non-linear switching between multiple
 * snapshots.
 */
export class MemfsSnapshotEngine {
  readonly #owner: object
  readonly #mod: PostgresMod
  readonly #rootPath: string
  readonly #libRootPath: string
  #trackingInstalled = false
  #trackingEnabled = false
  #dylibSpyInstalled = false
  #mutationSeq = 0
  #nodeVersions = new WeakMap<MemfsNode, number>()
  #dirtyNodes = new Set<MemfsNode>()
  #treeMutated = true
  #activeSnapshot: SnapshotRecord | null = null
  #activeNodeToPath = new WeakMap<MemfsNode, string>()
  #loadedDylibs = new Set<string>()
  #spiedDylibNodes = new WeakSet<MemfsNode>()

  readonly #preloadedDylibs: Set<string>

  constructor(
    owner: object,
    mod: PostgresMod,
    rootPath: string,
    preloadedDylibs: ReadonlySet<string> = new Set(),
    libRootPath = '/pglite/lib',
  ) {
    this.#owner = owner
    this.#mod = mod
    this.#rootPath = rootPath
    this.#preloadedDylibs = new Set(preloadedDylibs)
    this.#libRootPath = libRootPath
  }

  /**
   * Attach read spies to `.so` shared library files under `/pglite/lib` so we
   * can detect if Emscripten's `dlopen` dynamically instantiates a non-preloaded
   * library after a snapshot is taken. Zero overhead on PGDATA reads.
   */
  installDylibSpy(): void {
    if (this.#dylibSpyInstalled) return
    this.#dylibSpyInstalled = true

    const fs = getRuntimeFs(this.#mod)
    let libRoot: MemfsNode
    try {
      libRoot = fs.lookupPath(this.#libRootPath, { follow: false }).node
    } catch {
      return
    }

    const walk = (node: MemfsNode, currentPath: string) => {
      if (fs.isDir(node.mode)) {
        const children = node.contents as Record<string, MemfsNode> | undefined
        if (children) {
          for (const name of Object.keys(children)) {
            walk(children[name], `${currentPath}/${name}`)
          }
        }
      } else if (fs.isFile(node.mode) && node.name.endsWith('.so')) {
        this.#attachDylibNodeSpy(node, currentPath)
      }
    }

    walk(libRoot, this.#libRootPath)
  }

  #attachDylibNodeSpy(node: MemfsNode, fullPath: string): void {
    if (this.#preloadedDylibs.has(fullPath)) return
    if (this.#spiedDylibNodes.has(node)) return
    const origRead = node.stream_ops?.read
    if (!origRead) return
    this.#spiedDylibNodes.add(node)
    const loadedDylibs = this.#loadedDylibs
    node.stream_ops = {
      ...node.stream_ops,
      read(stream, buffer, offset, length, position) {
        if (position === 0 && length > 0) {
          loadedDylibs.add(fullPath)
        }
        return origRead.call(this, stream, buffer, offset, length, position)
      },
    }
  }

  #ensureTracking(): void {
    if (this.#trackingInstalled) return
    this.#trackingInstalled = true

    const memfs = getRuntimeMemfs(this.#mod)
    const opsTable = memfs?.ops_table
    if (!memfs || !opsTable) {
      // Fallback: full PGDATA reconciliation remains 100% sound without hooks.
      this.#trackingEnabled = false
      return
    }

    const markNodeDirty = (node: MemfsNode | undefined) => {
      if (!node) return
      this.#nodeVersions.set(node, ++this.#mutationSeq)
      this.#dirtyNodes.add(node)
    }

    const markTreeMutated = () => {
      this.#treeMutated = true
    }

    const origFileWrite = opsTable.file.stream.write
    if (origFileWrite) {
      const wrappedWrite: NonNullable<MemfsStreamOps['write']> = function (
        this: unknown,
        stream,
        buffer,
        offset,
        length,
        position,
        canOwn,
      ) {
        const res = origFileWrite.call(
          this,
          stream,
          buffer,
          offset,
          length,
          position,
          canOwn,
        )
        if (length > 0) {
          markNodeDirty(stream.node)
        }
        return res
      }
      opsTable.file.stream.write = wrappedWrite
      // MEMFS.stream_ops.msync invokes MEMFS.stream_ops.write directly.
      if (memfs.stream_ops && memfs.stream_ops.write === origFileWrite) {
        memfs.stream_ops.write = wrappedWrite
      }
    }

    const origFileSetattr = opsTable.file.node.setattr
    if (origFileSetattr) {
      const wrappedFileSetattr: NonNullable<MemfsNodeOps['setattr']> =
        function (this: unknown, node, attr) {
          origFileSetattr.call(this, node, attr)
          markNodeDirty(node)
        }
      opsTable.file.node.setattr = wrappedFileSetattr
      if (memfs.node_ops && memfs.node_ops.setattr === origFileSetattr) {
        memfs.node_ops.setattr = wrappedFileSetattr
      }
    }

    const dirOps = opsTable.dir.node
    const origMknod = dirOps.mknod
    if (origMknod) {
      const attachDylibNodeSpy = (node: MemfsNode, fullPath: string) =>
        this.#attachDylibNodeSpy(node, fullPath)
      const isFile = getRuntimeFs(this.#mod).isFile
      dirOps.mknod = function (this: unknown, parent, name, mode, dev) {
        const created = origMknod.call(this, parent, name, mode, dev)
        markTreeMutated()
        markNodeDirty(created)
        if (name.endsWith('.so') && isFile(created.mode)) {
          attachDylibNodeSpy(created, name)
        }
        return created
      }
    }

    const origRename = dirOps.rename
    if (origRename) {
      dirOps.rename = function (this: unknown, oldNode, newDir, newName) {
        origRename.call(this, oldNode, newDir, newName)
        markTreeMutated()
        markNodeDirty(oldNode)
      }
    }

    const origUnlink = dirOps.unlink
    if (origUnlink) {
      dirOps.unlink = function (this: unknown, parent, name) {
        origUnlink.call(this, parent, name)
        markTreeMutated()
      }
    }

    const origRmdir = dirOps.rmdir
    if (origRmdir) {
      dirOps.rmdir = function (this: unknown, parent, name) {
        origRmdir.call(this, parent, name)
        markTreeMutated()
      }
    }

    const origSymlink = dirOps.symlink
    if (origSymlink) {
      dirOps.symlink = function (this: unknown, parent, newName, oldPath) {
        const created = origSymlink.call(this, parent, newName, oldPath)
        markTreeMutated()
        return created
      }
    }

    const origDirSetattr = dirOps.setattr
    if (origDirSetattr) {
      dirOps.setattr = function (this: unknown, node, attr) {
        origDirSetattr.call(this, node, attr)
        markTreeMutated()
      }
    }

    this.#trackingEnabled = true
  }

  capture(jsState: SnapshotJsState): PGliteSnapshot {
    this.#ensureTracking()
    this.installDylibSpy()

    const fs = getRuntimeFs(this.#mod)
    const heap = this.#mod.HEAPU8.slice()

    const files = new Map<string, FileSnapshotEntry>()
    const dirs = new Map<string, DirSnapshotEntry>()
    const symlinks = new Map<string, SymlinkSnapshotEntry>()
    const nodeToPath = new WeakMap<MemfsNode, string>()
    let dataDirByteLength = 0

    const rootNode = fs.lookupPath(this.#rootPath, { follow: false }).node
    const walk = (node: MemfsNode, currentPath: string) => {
      if (fs.isDir(node.mode)) {
        dirs.set(currentPath, {
          mode: node.mode,
          atime: node.atime,
          mtime: node.mtime,
          ctime: node.ctime,
        })
        const children = node.contents as Record<string, MemfsNode> | undefined
        if (children) {
          for (const name of Object.keys(children)) {
            const child = children[name]
            const childPath =
              currentPath === '/' ? `/${name}` : `${currentPath}/${name}`
            walk(child, childPath)
          }
        }
      } else if (fs.isFile(node.mode)) {
        const used = node.usedBytes ?? 0
        const contents = node.contents as Uint8Array | undefined
        const data =
          contents && used > 0 ? contents.slice(0, used) : new Uint8Array(0)
        let version = this.#nodeVersions.get(node)
        if (version === undefined) {
          version = ++this.#mutationSeq
          this.#nodeVersions.set(node, version)
        }
        files.set(currentPath, {
          data,
          usedBytes: used,
          mode: node.mode,
          atime: node.atime,
          mtime: node.mtime,
          ctime: node.ctime,
          version,
        })
        nodeToPath.set(node, currentPath)
        dataDirByteLength += used
      } else if (fs.isLink(node.mode)) {
        symlinks.set(currentPath, {
          link: node.link ?? '',
          mode: node.mode,
          atime: node.atime,
          mtime: node.mtime,
          ctime: node.ctime,
        })
      }
    }

    walk(rootNode, this.#rootPath)

    const openFds: OpenFdSnapshotEntry[] = []
    for (const stream of this.#mod.FS ? fs.streams : []) {
      if (!stream || !stream.node) continue
      if (!fs.isFile(stream.node.mode)) continue

      let unlinked = false
      try {
        const lookedUp = fs.lookupPath(stream.path, { follow: false }).node
        if (lookedUp !== stream.node) {
          unlinked = true
        }
      } catch {
        unlinked = true
      }

      if (unlinked) {
        const used = stream.node.usedBytes ?? 0
        const contents = stream.node.contents as Uint8Array | undefined
        openFds.push({
          fd: stream.fd,
          path: stream.path,
          flags: stream.flags,
          position: stream.position,
          unlinked: true,
          unlinkedFile: {
            data:
              contents && used > 0
                ? contents.slice(0, used)
                : new Uint8Array(0),
            usedBytes: used,
            mode: stream.node.mode,
            atime: stream.node.atime,
            mtime: stream.node.mtime,
            ctime: stream.node.ctime,
          },
        })
      } else {
        openFds.push({
          fd: stream.fd,
          path: stream.path,
          flags: stream.flags,
          position: stream.position,
          unlinked: false,
        })
      }
    }

    const record: SnapshotRecord = {
      owner: this.#owner,
      disposed: false,
      heap,
      heapByteLength: heap.byteLength,
      fileCount: files.size,
      dataDirByteLength,
      files,
      dirs,
      symlinks,
      openFds,
      loadedDylibs: new Set(this.#loadedDylibs),
      jsState,
    }

    if (this.#trackingEnabled) {
      this.#activeSnapshot = record
      this.#activeNodeToPath = nodeToPath
      this.#dirtyNodes.clear()
      this.#treeMutated = false
    }

    return new PGliteMemorySnapshot(record, (disposedRecord) => {
      if (this.#activeSnapshot === disposedRecord) {
        this.#activeSnapshot = null
        this.#treeMutated = true
        this.#dirtyNodes.clear()
      }
    })
  }

  restore(snapshot: PGliteSnapshot): SnapshotJsState {
    const record = snapshotRecords.get(snapshot)
    if (!record || record.owner !== this.#owner) {
      throw new SnapshotError(
        'INSTANCE_MISMATCH',
        'Snapshot does not belong to this PGlite instance.',
      )
    }
    if (record.disposed || !record.heap) {
      throw new SnapshotError(
        'SNAPSHOT_DISPOSED',
        'Cannot restore a snapshot that has been disposed.',
      )
    }

    // Reject restore if an un-preloaded `.so` shared library was dynamically
    // loaded via Emscripten dlopen after this snapshot was captured. Emscripten's
    // JS-side LDSO cache retains pointers into WASM linear memory allocated
    // post-snapshot, which rolling back HEAPU8 would invalidate.
    for (const dylib of this.#loadedDylibs) {
      if (!record.loadedDylibs.has(dylib)) {
        throw new SnapshotError(
          'DYLIB_LOADED_AFTER_SNAPSHOT',
          `Cannot restore snapshot because shared library "${dylib}" was dynamically loaded after the snapshot was captured. Load or exercise the library before calling snapshot() (or register it in options.extensions).`,
        )
      }
    }

    const currentHeap = this.#mod.HEAPU8
    if (currentHeap.byteLength < record.heap.byteLength) {
      throw new SnapshotError(
        'INVALID_STATE',
        `WASM linear memory (${currentHeap.byteLength} bytes) is smaller than snapshot (${record.heap.byteLength} bytes).`,
      )
    }

    // 1. Restore WebAssembly linear memory (PostgreSQL shared_buffers, globals,
    //    MemoryContexts, sbrk/dlmalloc state, GUCs, prepared statements, etc.).
    //    If memory grew after the snapshot was taken, zero-fill pages above the
    //    snapshot boundary so no stale allocations leak across restores.
    currentHeap.set(record.heap)
    if (currentHeap.byteLength > record.heap.byteLength) {
      currentHeap.fill(0, record.heap.byteLength)
    }

    // 2. Reconcile PGDATA inside Emscripten MEMFS.
    const fs = getRuntimeFs(this.#mod)
    if (
      this.#trackingEnabled &&
      this.#activeSnapshot === record &&
      !this.#treeMutated
    ) {
      // Fast path: no files/dirs/symlinks were created, deleted, or renamed
      // since this snapshot was captured or last restored. Only rewrite the
      // exact MEMFS file nodes touched since then.
      for (const dirtyNode of this.#dirtyNodes) {
        const path = this.#activeNodeToPath.get(dirtyNode)
        if (!path) continue
        const fileSnap = record.files.get(path)
        if (!fileSnap) continue
        this.#restoreFileNode(dirtyNode, fileSnap)
      }
      this.#dirtyNodes.clear()
    } else {
      this.#reconcileFullTree(fs, record)
    }

    // 3. Reconcile open Emscripten file descriptors against PostgreSQL's VfdCache.
    this.#reconcileOpenFds(fs, record)

    return record.jsState
  }

  #restoreFileNode(node: MemfsNode, fileSnap: FileSnapshotEntry): void {
    const existing = node.contents as Uint8Array | undefined
    if (
      existing &&
      fileSnap.usedBytes > 0 &&
      existing.byteLength >= fileSnap.usedBytes &&
      existing.byteLength <= Math.max(fileSnap.usedBytes * 2, 65536)
    ) {
      existing.set(fileSnap.data)
      node.usedBytes = fileSnap.usedBytes
    } else {
      node.contents = fileSnap.data.slice()
      node.usedBytes = fileSnap.usedBytes
    }
    node.mode = fileSnap.mode
    node.atime = fileSnap.atime
    node.mtime = fileSnap.mtime
    node.ctime = fileSnap.ctime
    this.#nodeVersions.set(node, fileSnap.version)
  }

  #reconcileFullTree(fs: EmscriptenFsRuntime, record: SnapshotRecord): void {
    const curFiles: string[] = []
    const curDirs: string[] = []
    const curSymlinks: string[] = []

    const rootNode = fs.lookupPath(this.#rootPath, { follow: false }).node
    const scan = (node: MemfsNode, currentPath: string) => {
      if (fs.isDir(node.mode)) {
        curDirs.push(currentPath)
        const children = node.contents as Record<string, MemfsNode> | undefined
        if (children) {
          for (const name of Object.keys(children)) {
            const child = children[name]
            const childPath =
              currentPath === '/' ? `/${name}` : `${currentPath}/${name}`
            scan(child, childPath)
          }
        }
      } else if (fs.isFile(node.mode)) {
        curFiles.push(currentPath)
      } else if (fs.isLink(node.mode)) {
        curSymlinks.push(currentPath)
      }
    }
    scan(rootNode, this.#rootPath)

    // Remove files and symlinks that did not exist at snapshot time (or changed kind).
    for (const p of curFiles) {
      if (!record.files.has(p)) {
        fs.unlink(p)
      }
    }
    for (const p of curSymlinks) {
      const savedLink = record.symlinks.get(p)
      if (!savedLink) {
        fs.unlink(p)
      }
    }
    // Remove extra directories deepest-first.
    for (const d of curDirs.sort((a, b) => b.length - a.length)) {
      if (!record.dirs.has(d)) {
        fs.rmdir(d)
      }
    }

    // Ensure all snapshot directories exist shallowest-first and restore metadata.
    const sortedDirs = [...record.dirs.entries()].sort(
      (a, b) => a[0].length - b[0].length,
    )
    for (const [d, dirSnap] of sortedDirs) {
      let node: MemfsNode
      try {
        node = fs.lookupPath(d, { follow: false }).node
      } catch {
        fs.mkdir(d, dirSnap.mode)
        node = fs.lookupPath(d, { follow: false }).node
      }
      node.mode = dirSnap.mode
      node.atime = dirSnap.atime
      node.mtime = dirSnap.mtime
      node.ctime = dirSnap.ctime
    }

    // Restore all snapshot files (skipping unmodified nodes when tracking is enabled).
    const nextNodeToPath = new WeakMap<MemfsNode, string>()
    for (const [p, fileSnap] of record.files) {
      let node: MemfsNode | undefined
      try {
        node = fs.lookupPath(p, { follow: false }).node
      } catch {
        node = undefined
      }

      if (!node) {
        fs.writeFile(p, fileSnap.data.slice(), { mode: fileSnap.mode })
        node = fs.lookupPath(p, { follow: false }).node
        node.mode = fileSnap.mode
        node.atime = fileSnap.atime
        node.mtime = fileSnap.mtime
        node.ctime = fileSnap.ctime
        this.#nodeVersions.set(node, fileSnap.version)
      } else if (
        !this.#trackingEnabled ||
        this.#nodeVersions.get(node) !== fileSnap.version
      ) {
        this.#restoreFileNode(node, fileSnap)
      }

      nextNodeToPath.set(node, p)
    }

    // Restore symlinks.
    for (const [p, linkSnap] of record.symlinks) {
      let existing: MemfsNode | undefined
      try {
        existing = fs.lookupPath(p, { follow: false }).node
      } catch {
        existing = undefined
      }
      if (
        !existing ||
        !fs.isLink(existing.mode) ||
        existing.link !== linkSnap.link
      ) {
        if (existing) {
          fs.unlink(p)
        }
        fs.symlink(linkSnap.link, p)
        existing = fs.lookupPath(p, { follow: false }).node
      }
      existing.mode = linkSnap.mode
      existing.atime = linkSnap.atime
      existing.mtime = linkSnap.mtime
      existing.ctime = linkSnap.ctime
    }

    if (this.#trackingEnabled) {
      this.#activeSnapshot = record
      this.#activeNodeToPath = nextNodeToPath
      this.#dirtyNodes.clear()
      this.#treeMutated = false
    }
  }

  #reconcileOpenFds(fs: EmscriptenFsRuntime, record: SnapshotRecord): void {
    const snapFdMap = new Map<number, OpenFdSnapshotEntry>()
    for (const entry of record.openFds) {
      snapFdMap.set(entry.fd, entry)
    }

    // 1. Close any regular-file FDs that should not be open or no longer match
    //    the snapshot's target node/path/flags. Never touch stdio/tty/pipes.
    for (const stream of [...fs.streams]) {
      if (!stream || !stream.node) continue
      if (!fs.isFile(stream.node.mode)) continue

      const saved = snapFdMap.get(stream.fd)
      if (!saved || saved.unlinked) {
        try {
          fs.close(stream)
        } catch {
          // Ignore already-closed stream errors.
        }
        continue
      }

      let liveNode: MemfsNode | undefined
      try {
        liveNode = fs.lookupPath(saved.path, { follow: false }).node
      } catch {
        liveNode = undefined
      }
      if (
        !liveNode ||
        stream.node !== liveNode ||
        stream.flags !== saved.flags ||
        stream.path !== saved.path
      ) {
        try {
          fs.close(stream)
        } catch {
          // Ignore already-closed stream errors.
        }
      }
    }

    // 2. Reopen missing FDs at their exact original descriptor numbers and
    //    restore stream positions for all snapshot-era regular-file FDs.
    const memfs = getRuntimeMemfs(this.#mod)
    for (const saved of record.openFds) {
      let liveNode: MemfsNode
      if (saved.unlinked && saved.unlinkedFile && memfs?.createNode) {
        const detached = memfs.createNode(
          null,
          saved.path.split('/').pop() ?? 'unlinked',
          saved.unlinkedFile.mode,
          0,
        )
        detached.contents = saved.unlinkedFile.data.slice()
        detached.usedBytes = saved.unlinkedFile.usedBytes
        detached.atime = saved.unlinkedFile.atime
        detached.mtime = saved.unlinkedFile.mtime
        detached.ctime = saved.unlinkedFile.ctime
        liveNode = detached
      } else {
        liveNode = fs.lookupPath(saved.path, { follow: false }).node
      }

      const current = fs.streams[saved.fd]
      if (!current) {
        fs.createStream(
          {
            node: liveNode,
            path: saved.path,
            flags: saved.flags,
            seekable: true,
            position: saved.position,
            stream_ops: liveNode.stream_ops,
            ungotten: [],
            error: false,
          },
          saved.fd,
        )
      } else {
        current.position = saved.position
        current.error = false
      }
    }
  }
}
